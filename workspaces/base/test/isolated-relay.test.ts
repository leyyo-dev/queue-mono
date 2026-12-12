import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, connections, DeveloperError, isolated, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  QueueHost,
  QueueSetup,
  queues,
  workers,
  type FailedJob,
  type Job,
  type QueueSettings,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import type { JobDesk } from './fixtures/isolated/job-desk.ts';

const QUEUE = 'reports.build-monthly';
const FAILED_AT = '2026-12-02T10:00:00.000Z';

/** A memory queue that lists and retries its failed jobs, as BullMQ and pg-boss do. */
class QueueMemoryFailed extends QueueMemory {
  override readonly hasFailedJobs: boolean = true;
  /** The ids each retry got, with the correlation id it ran in. */
  readonly retried: { ids: string[]; correlationId: string | undefined }[] = [];
  /** The correlation id each list ran in. */
  readonly listedIn: (string | undefined)[] = [];

  static override create(name?: string): QueueSetup<QueueMemoryFailed, QueueMemoryOptions> {
    return new QueueSetup<QueueMemoryFailed, QueueMemoryOptions>(
      name,
      (settings, n) => new QueueMemoryFailed(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, QueueMemoryOptions>,
  ) {
    super(name, settings);
  }

  protected override findFailedJobs(
    queue: string,
    limit: number,
    offset: number,
  ): Promise<{ readonly items: readonly FailedJob[]; readonly total: number }> {
    this.listedIn.push(asl.correlationId);
    const failed = [...this.native.values()]
      .filter((j) => j.queue === queue && j.state === 'failed')
      .map((j) => ({
        queue,
        id: j.id,
        attempts: j.attempts,
        reason: 'leyyo.core.NotFoundError',
        failedAt: FAILED_AT,
      }));
    return Promise.resolve({ items: failed.slice(offset, offset + limit), total: failed.length });
  }

  protected override retryFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    this.retried.push({ ids: [...ids], correlationId: asl.correlationId });
    for (const id of ids) {
      const job = this.native.get(id);
      if (job?.queue === queue && job.state === 'failed') {
        job.state = 'waiting';
      }
    }
    return Promise.resolve();
  }
}

const desk = isolated.entry<JobDesk>(
  'queue-test.JobDesk',
  new URL('./fixtures/isolated/job-desk.ts', import.meta.url),
);

/** Adds jobs that wait and marks them failed, as a worker's last try would. */
const failJobs = async (queue: QueueMemoryFailed, count: number): Promise<string[]> => {
  const ids = await queue.addMany(
    QUEUE,
    Array.from({ length: count }, (_, index) => ({ data: { index }, delayMs: 60_000 })),
  );
  for (const id of ids) {
    const job = queue.native.get(id);
    assert.ok(job);
    job.state = 'failed';
    job.attempts = 3;
  }
  return ids;
};

/** The error a call rejects with. */
const errorOf = (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => undefined,
    (e: unknown) => e,
  );

beforeEach(() => {
  // Worker threads of the tests load the TypeScript sources of the packages, as this process does.
  isolated.$testUseExecArgv(['--conditions=@leyyo/queue-mono', '--import', 'tsx']);
});

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  connections.$testReset();
  queues.$testReset();
  await testResets.$testRun();
});

describe('calls of an isolated worker on jobs', { timeout: 60_000 }, () => {
  test('[queue-t261] listFailed in a worker reads the page of the main thread connection in the call context', async () => {
    const queue = QueueMemoryFailed.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const ids = await failJobs(queue, 3);
      const { result, callerId } = await asl.run('cron', async () => ({
        result: await desk.run('listFailed', [undefined, QUEUE, { limit: 2, offset: 1 }]),
        callerId: asl.correlationId,
      }));
      // The page as the API types it: plain records, the time as its ISO text.
      assert.deepEqual(result.page, {
        items: ids.slice(1, 3).map((id) => ({
          queue: QUEUE,
          id,
          attempts: 3,
          reason: 'leyyo.core.NotFoundError',
          failedAt: FAILED_AT,
        })),
        pagination: { limit: 2, offset: 1, total: 3 },
      });
      assert.equal(result.correlationId, callerId);
      assert.deepEqual(queue.listedIn, [callerId]);
      // An out-of-range page is corrected on the main thread, never refused.
      const corrected = await desk.run('listFailed', [undefined, QUEUE, { limit: 500 }]);
      assert.deepEqual(corrected.page.pagination, { limit: 100, offset: 0, total: 3 });
    } finally {
      await host.close();
    }
    assert.equal(isolated.relay.has('leyyo.queue.list-failed'), false);
  });

  test('[queue-t262] retryFailed in a worker retries on the main thread connection; its refusal comes back as its class', async () => {
    const queue = QueueMemoryFailed.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const [first, second] = await failJobs(queue, 2);
      assert.ok(first !== undefined && second !== undefined);
      const { workerId, callerId } = await asl.run('cron', async () => ({
        workerId: await desk.run('retryFailed', [undefined, QUEUE, [first]]),
        callerId: asl.correlationId,
      }));
      assert.equal(workerId, callerId);
      assert.deepEqual(queue.retried, [{ ids: [first], correlationId: callerId }]);
      testMatch.like(await queue.findJob(QUEUE, first), { state: 'waiting' });
      testMatch.like(await queue.findJob(QUEUE, second), { state: 'failed' });
      // An empty id is refused by the main thread's checks.
      const refused = await errorOf(desk.run('retryFailed', [undefined, QUEUE, ['']]));
      assert.ok(refused instanceof DeveloperError);
      assert.equal(refused.code, 'leyyo.queue.invalid-options');
      assert.match(refused.stack ?? '', /relay leyyo\.queue\.retry-failed/);
    } finally {
      await host.close();
    }
    assert.equal(isolated.relay.has('leyyo.queue.retry-failed'), false);
  });

  test('[queue-t263] findJob in a worker answers what the main thread connection knows, or undefined', async () => {
    const queue = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const id = await queue.add(QUEUE, { data: { orderId: 'o-1' }, delayMs: 60_000 });
      assert.deepEqual(await desk.run('findJob', [undefined, QUEUE, id]), {
        queue: QUEUE,
        id,
        state: 'delayed',
        attempts: 0,
      });
      assert.equal(await desk.run('findJob', [undefined, QUEUE, 'unknown']), undefined);
      // A queue name the main thread refuses fails the worker's call with that error.
      const refused = await errorOf(desk.run('findJob', [undefined, 'Bad Name', id]));
      assert.ok(refused instanceof DeveloperError);
      assert.equal(refused.code, 'leyyo.queue.invalid-queue');
      assert.match(refused.stack ?? '', /relay leyyo\.queue\.find-job/);
    } finally {
      await host.close();
    }
    assert.equal(isolated.relay.has('leyyo.queue.find-job'), false);
  });

  test('[queue-t264] queues.get in a worker answers a stub of the main thread connection that opens nothing and relays its calls', async () => {
    const jobs = QueueMemory.create('jobs').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    const received: Job[] = [];
    const processor = await jobs.process({
      queue: 'emails.send-receipt',
      handler: (job) => {
        received.push(job);
        return Promise.resolve();
      },
    });
    try {
      // The worker attached nothing and opens nothing; what only an open connection does is refused.
      assert.deepEqual(await desk.run('view', ['jobs']), {
        attached: 0,
        tech: 'relay',
        isConnected: false,
        nativeError: 'leyyo.queue.relayed-connection',
        isSameStub: true,
      });
      // Its add is made on the main thread's connection of the name, in the call's context.
      const { id, callerId } = await asl.run('cron', async () => ({
        id: await desk.run('add', ['jobs', 'emails.send-receipt', 'o-9']),
        callerId: asl.correlationId,
      }));
      await testTool.until(() => received.length === 1);
      const [job] = received;
      assert.ok(job);
      assert.equal(job.id, id);
      assert.deepEqual(job.data, { orderId: 'o-9' });
      assert.equal(job.headers['correlation-id'], callerId);
      // Its cancel too: the delayed job is taken out on the main thread.
      const cancelled = await desk.run('addAndCancel', ['jobs', 'emails.send-later', 'o-10']);
      assert.equal(cancelled.isCancelled, true);
      assert.equal(await jobs.findJob('emails.send-later', cancelled.id), undefined);
      // A name the main thread has not attached is its error, revived as its class.
      const missing = await errorOf(desk.run('add', ['absent', 'emails.send-receipt', 'o-11']));
      assert.ok(missing instanceof DeveloperError);
      assert.equal(missing.code, 'leyyo.queue.not-found');
    } finally {
      await processor.stop();
      await host.close();
    }
    assert.equal(isolated.relay.has('leyyo.queue.add'), false);
  });
});
