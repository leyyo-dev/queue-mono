import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Field,
  HandlerTimeoutError,
  Input,
  logger,
  messaging,
  Output,
  ValidationError,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnJob,
  QueueJobInvalidError,
  queues,
  QueueWorkerStoppedError,
  Worker,
  workers,
  type JobOutcome,
  type WireReceived,
} from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

/** A connected memory queue named `main`. */
async function open(): Promise<QueueMemory> {
  const queue = QueueMemory.create().configure({}).attach();
  await queue.connect();
  return queue;
}

/** A job as a platform hands it over. */
function received(id: string, data: unknown, more: Partial<WireReceived> = {}): WireReceived {
  return {
    id,
    value: JSON.stringify(data),
    headers: { 'content-type': 'application/json' },
    attempt: 1,
    retries: 3,
    ...more,
  };
}

class ResizeImage {
  @Field('leyyo.core.PlainText')
  path!: string;
}

const resized: string[] = [];

class NotifyUser {
  @Field('leyyo.core.Email')
  to!: string;
}

const notified: string[] = [];

@Worker()
class NotifyWorker {
  @OnJob('emails.notify-user')
  @Input(NotifyUser)
  @Output('undefined')
  notify(data: NotifyUser): Promise<void> {
    notified.push(data.to);
    return Promise.resolve();
  }
}

@Worker()
class ImageWorker {
  @OnJob('images.resize-image')
  @Input(ResizeImage)
  @Output('undefined')
  resize(data: ResizeImage): Promise<void> {
    resized.push(data.path);
    return Promise.resolve();
  }
}

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  queues.$testReset();
  logger.$testReset();
  resized.length = 0;
  notified.length = 0;
});

describe('push delivery', () => {
  test('[queue-t207] a pushed worker runs the jobs it is handed and answers each outcome in order', async () => {
    const queue = await open();
    const seen: string[] = [];
    const processor = await queue.process<{ n: number }>({
      queue: 'images.resize-image',
      mode: 'push',
      handler: (job) => {
        seen.push(`${job.id}:${String(job.attempt)}:${String(messaging.destination)}`);
        if (job.data.n === 2) {
          return Promise.reject(new Error('flaky'));
        }
        if (job.data.n === 3) {
          return Promise.reject(new ValidationError({ field: 'n' }));
        }
        return Promise.resolve();
      },
    });
    // A job added to the queue is not taken: no worker of the driver runs.
    const added = await queue.add('images.resize-image', { data: { n: 9 } });
    const outcomes = await processor.deliver([
      received('a', { n: 1 }),
      received('b', { n: 2 }, { attempt: 2 }),
      received('c', { n: 3 }),
      received('d', { n: 4 }, { headers: { 'data-version': 'x' } }),
    ]);
    testMatch.same(
      outcomes.map((o) => (o.isOk ? 'ok' : o.isFinal ? 'final' : 'retry')),
      ['ok', 'retry', 'final', 'final'],
    );
    const last = outcomes[3] as Extract<JobOutcome, { isOk: false }>;
    assert.ok(last.error instanceof QueueJobInvalidError);
    testMatch.same(seen.sort(), [
      'a:1:images.resize-image',
      'b:2:images.resize-image',
      'c:1:images.resize-image',
    ]);
    testMatch.like(await queue.findJob('images.resize-image', added), { state: 'waiting' });
    testMatch.same(await processor.deliver([]), []);
    await processor.stop();
  });

  test('[queue-t208] a pushed worker runs at most its concurrency at once', async () => {
    const queue = await open();
    let running = 0;
    let most = 0;
    const processor = await queue.process({
      queue: 'images.resize-image',
      mode: 'push',
      concurrency: 2,
      handler: async () => {
        running++;
        most = Math.max(most, running);
        await testTool.settle(20);
        running--;
      },
    });
    const outcomes = await processor.deliver(
      ['a', 'b', 'c', 'd', 'e'].map((id) => received(id, {})),
    );
    assert.equal(outcomes.filter((o) => o.isOk).length, 5);
    assert.equal(most, 2);
    await processor.stop();
  });

  test('[queue-t209] a stopped pushed worker answers failed tries; a pulling one and bad input are refused', async () => {
    const queue = await open();
    const handler = (): Promise<void> => Promise.resolve();
    const pushed = await queue.process({ queue: 'images.resize-image', mode: 'push', handler });
    await pushed.stop();
    const [stopped] = await pushed.deliver([received('a', {})]);
    assert.ok(stopped !== undefined && !stopped.isOk && !stopped.isFinal);
    assert.ok(stopped.error instanceof QueueWorkerStoppedError);

    const pulled = await queue.process({ queue: 'images.crop-image', handler });
    assert.equal(
      await testTool.rejectionCodeOf(() => pulled.deliver([received('a', {})])),
      'leyyo.queue.not-push',
    );
    await pulled.stop();

    const other = await queue.process({ queue: 'images.rotate-image', mode: 'push', handler });
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        other.deliver([{ id: 'a', value: '{}', headers: {}, attempt: 0, retries: 1 }]),
      ),
      'leyyo.queue.invalid-options',
    );
    await other.stop();
    for (const options of [
      { mode: 'poll' as 'push' },
      { mode: 'push' as const, rateLimit: { max: 1, durationMs: 1000 } },
    ]) {
      assert.equal(
        await testTool.rejectionCodeOf(() =>
          queue.process({ queue: 'images.rotate-image', handler, ...options }),
        ),
        'leyyo.queue.invalid-options',
      );
    }
  });

  test('[queue-t210] workers mounted in push mode take the jobs of workers.deliver', async () => {
    await open();
    assert.equal(workers.mode, 'pull');
    workers.useMode('push');
    await workers.mount({ workers: [ImageWorker] });
    const outcomes = await workers.deliver('images.resize-image', [
      received('a', { path: '/a.png' }),
      received('b', {}),
    ]);
    testMatch.same(
      outcomes.map((o) => (o.isOk ? 'ok' : o.isFinal ? 'final' : 'retry')),
      ['ok', 'final'],
    );
    testMatch.same(resized, ['/a.png']);
    assert.equal(
      await testTool.rejectionCodeOf(() => workers.deliver('images.crop-image', [])),
      'leyyo.queue.no-push-worker',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => {
        workers.useMode('poll' as 'push');
      }),
      'leyyo.queue.invalid-options',
    );
    await workers.stop();
    const [late] = await workers.deliver('images.resize-image', [received('c', { path: '/c' })]);
    assert.ok(late !== undefined && !late.isOk && !late.isFinal);
    assert.ok(late.error instanceof QueueWorkerStoppedError);
  });

  test('[queue-t249] a pushed job runs the input check of a pulled one: data that breaks it fails for good, unrun', async () => {
    const queue = await open();
    await workers.mount({ workers: [NotifyWorker] });
    const pulled = await queue.add('emails.notify-user', {
      data: { to: 'not an address' },
      retries: 3,
    });
    await testTool.settle(20);
    testMatch.like(await queue.findJob('emails.notify-user', pulled), {
      state: 'failed',
      attempts: 1,
    });
    await workers.stop();
    workers.$testReset();

    workers.useMode('push');
    await workers.mount({ workers: [NotifyWorker] });
    const outcomes = await workers.deliver('emails.notify-user', [
      received('a', { to: 'not an address' }),
      received('b', { to: 'a@example.com' }),
    ]);
    const [bad, good] = outcomes;
    assert.ok(bad !== undefined && !bad.isOk && bad.isFinal);
    assert.ok(bad.error instanceof ValidationError);
    assert.ok(good?.isOk);
    testMatch.same(notified, ['a@example.com']);
  });
  test('[queue-t269] a pushed try that timed out is answered only once its handler ended', async () => {
    vi.useFakeTimers();
    try {
      const queue = QueueMemory.create('pushed-stuck')
        .configure({ jobTimeoutMs: 1000, jobGraceMs: 500 })
        .attach();
      await queue.connect();
      let end: () => void = () => undefined;
      let hasEnded = false;
      const processor = await queue.process({
        queue: 'images.resize-image',
        mode: 'push',
        // Ignores its signal: it runs on past its timeout and its grace.
        handler: () =>
          new Promise<void>((resolve) => {
            end = () => {
              hasEnded = true;
              resolve();
            };
          }),
      });
      const answer: { outcomes?: JobOutcome[] } = {};
      void processor.deliver([received('a', {})]).then((outcomes) => {
        answer.outcomes = outcomes;
      });
      await vi.advanceTimersByTimeAsync(10_000);
      // Timed out and past its grace, but still running here: not answered yet.
      assert.equal(answer.outcomes === undefined, true);
      end();
      await vi.advanceTimersByTimeAsync(10);
      assert.equal(hasEnded, true);
      const [outcome] = answer.outcomes ?? [];
      assert.ok(outcome !== undefined && !outcome.isOk && !outcome.isFinal);
      assert.ok(outcome.error instanceof HandlerTimeoutError);
      await processor.stop();
    } finally {
      vi.useRealTimers();
    }
  });
});
