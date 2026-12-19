import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, callDeadline, config, logger, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { outboxes } from '@leyyo/outbox';
import {
  QueueJobExpiredError,
  queueMetrics,
  queues,
  type JobOutcome,
  type WireReceived,
} from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import { sqls } from '@leyyo/sql';
import { SqlSqlite } from '@leyyo/sql-sqlite';

/** A connected memory queue named `main`. */
async function open(): Promise<QueueMemory> {
  const queue = QueueMemory.create().configure({}).attach();
  await queue.connect();
  return queue;
}

afterEach(async () => {
  vi.unstubAllEnvs();
  for (const q of queues.list()) {
    await q.close();
  }
  for (const db of sqls.list()) {
    await db.close();
  }
  queueMetrics.$testReset();
  queues.$testReset();
  sqls.$testReset();
  logger.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('the deadline of a job', () => {
  test('[queue-t327] deadline writes the Deadline header from a Date or epoch milliseconds, never from the call that adds; a wrong time and an own Deadline header are refused', async () => {
    const queue = await open();
    const at = Date.UTC(2099, 0, 2, 3, 4, 5, 250);
    const headersOf = (id: string): Readonly<Record<string, string>> =>
      queue.native.get(id)?.wire.headers ?? {};
    const byDate = await queue.add('emails.send-welcome', { data: 1, deadline: new Date(at) });
    const byNumber = await queue.add('emails.send-welcome', { data: 2, deadline: at });
    assert.equal(headersOf(byDate)['Deadline'], '2099-01-02T03:04:05.250Z');
    assert.equal(headersOf(byNumber)['Deadline'], '2099-01-02T03:04:05.250Z');
    // A call with a deadline of its own adds a job without one: the job outlives the call.
    const plain = await asl.run('test', () => {
      callDeadline.set(1000);
      return queue.add('emails.send-welcome', { data: 3 });
    });
    testMatch.same(
      Object.keys(headersOf(plain)).filter((k) => /deadline|request-timeout/i.test(k)),
      [],
    );
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: 4, deadline: Number.NaN }),
      ),
      'leyyo.core.call-deadline.invalid-time',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: 5, headers: { deadline: 'tomorrow' } }),
      ),
      'leyyo.queue.reserved-header',
    );
  });

  test('[queue-t328] a try that comes after the deadline is not run: the job fails for good, logged and counted, and a job in time runs with the time left', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const lines = logger.$testCapture();
    const queue = await open();
    const left: (number | undefined)[] = [];
    let runs = 0;
    const processor = await queue.process<string>({
      queue: 'emails.send-welcome',
      handler: (job) => {
        runs++;
        left.push(callDeadline.remainingMs);
        return job.data === 'late' ? Promise.reject(new TypeError('once')) : Promise.resolve();
      },
    });
    // Its first try is in time and fails; its second comes after the deadline.
    const late = await queue.add('emails.send-welcome', {
      data: 'late',
      retries: 3,
      retryDelayMs: 150,
      deadline: Date.now() + 60,
    });
    const timely = await queue.add('emails.send-welcome', {
      data: 'timely',
      deadline: new Date(Date.now() + 60_000),
    });
    await testTool.until(() => queue.native.get(late)?.state === 'failed', { timeoutMs: 3000 });
    await processor.stop();
    assert.equal(runs, 2);
    assert.equal(queue.native.get(timely)?.state, 'completed');
    assert.ok(left[0] !== undefined && left[0] <= 60);
    assert.ok(left[1] !== undefined && left[1] > 50_000 && left[1] <= 60_000);
    const line = lines.find((l) => l.message === 'a job past its deadline is not run and fails');
    testMatch.like(line?.fields, {
      driver: 'memory',
      queue: 'emails.send-welcome',
      jobId: late,
      attempt: 2,
    });
    const labels = { connection: 'main', queue: 'emails.send-welcome' };
    testMatch.same(
      infra.metrics.get('queue_jobs_expired_total')?.calls.map((c) => c.labels),
      [labels],
    );
  });

  test('[queue-t329] a pushed job past its deadline answers a final failure without its handler, and gives the context that delivers it no deadline', async () => {
    const queue = await open();
    let runs = 0;
    const processor = await queue.process({
      queue: 'images.resize-image',
      mode: 'push',
      handler: () => {
        runs++;
        return Promise.resolve();
      },
    });
    const received = (id: string, headers: Record<string, string>): WireReceived => ({
      id,
      value: '{}',
      headers: { 'content-type': 'application/json', ...headers },
      attempt: 1,
      retries: 3,
    });
    const [outcomes, outer] = await asl.run('test', async () => [
      await processor.deliver([
        // As a platform's HTTP delivery hands the header over: in lower case.
        received('a', { deadline: '2001-01-01T00:00:00Z' }),
        received('b', { deadline: new Date(Date.now() + 60_000).toISOString() }),
        received('c', { deadline: 'not a time' }),
      ]),
      callDeadline.remainingMs,
    ]);
    testMatch.same(
      outcomes.map((o) => (o.isOk ? 'ok' : o.isFinal ? 'final' : 'retry')),
      ['final', 'ok', 'ok'],
    );
    const first = outcomes[0] as Extract<JobOutcome, { isOk: false }>;
    assert.ok(first.error instanceof QueueJobExpiredError);
    testMatch.like(first.error.params, {
      name: 'images.resize-image',
      deadline: '2001-01-01T00:00:00Z',
    });
    assert.equal(runs, 2);
    assert.equal(outer, undefined);
    await processor.stop();
  });

  test('[queue-t330] a job added in a transaction keeps its deadline through the outbox', async () => {
    vi.stubEnv('DEPLOY_ENV', 'test');
    config.load({ sources: [testTool.source()] });
    const db = SqlSqlite.create('records').configure({ file: ':memory:' }).attach();
    await db.connect();
    const queue = QueueMemory.create('jobs').configure({}).attach();
    await queue.connect();
    const at = Date.UTC(2099, 5, 6, 7, 8, 9);
    await db.transaction(async (tx) => {
      await queue.add('emails.send-welcome', { data: 1, deadline: new Date(at) }, { tx });
      await queue.add('emails.send-welcome', { data: 2, deadline: at }, { tx });
    });
    assert.equal(await outboxes.get().runOnce(), 2);
    testMatch.same(
      [...queue.native.values()].map((j) => j.wire.headers['Deadline']),
      ['2099-06-06T07:08:09.000Z', '2099-06-06T07:08:09.000Z'],
    );
  });
});
