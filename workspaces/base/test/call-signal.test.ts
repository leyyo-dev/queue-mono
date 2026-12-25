import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  callSignal,
  HandlerTimeoutError,
  logger,
  NoInput,
  Output,
  type HandlerContext,
} from '@leyyo/core';
import { OnJob, QUEUE_JOB, queues, QueueUnavailableError, Worker, workers } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import { LeasedQueue } from './fixtures/flaky.ts';

/** What a running handler saw: the signal its outgoing calls take, and the one of its job. */
interface Seen {
  readonly call: AbortSignal | undefined;
  readonly job: AbortSignal;
}

const seen: Seen[] = [];
let ended = Promise.withResolvers<undefined>();

@Worker()
class PaymentWorker {
  @OnJob('payments.capture')
  @NoInput()
  @Output('undefined')
  async capture(_data: unknown, ctx: HandlerContext): Promise<void> {
    seen.push({ call: callSignal.signal, job: ctx.get(QUEUE_JOB).signal });
    await ended.promise;
  }
}

/** Runs `payments.capture` on the queue, by a plain handler or the decorated worker. */
async function run(queue: QueueMemory, kind: 'plain' | 'decorated'): Promise<void> {
  await queue.connect();
  if (kind === 'plain') {
    await queue.process({
      queue: 'payments.capture',
      handler: async (job) => {
        seen.push({ call: callSignal.signal, job: job.signal });
        await ended.promise;
      },
    });
  } else {
    await workers.mount({ workers: [PaymentWorker] });
  }
  await queue.add('payments.capture', { data: {}, retries: 0 });
  await vi.advanceTimersByTimeAsync(10);
  assert.equal(seen.length, 1);
}

afterEach(async () => {
  ended.resolve(undefined);
  vi.useRealTimers();
  for (const queue of queues.list()) {
    await queue.close();
  }
  seen.length = 0;
  ended = Promise.withResolvers<undefined>();
  workers.$testReset();
  queues.$testReset();
  logger.$testReset();
});

describe.each(['plain', 'decorated'] as const)('the call signal of a %s handler', (kind) => {
  test('[queue-t375] the outgoing calls of a job end at its timeout, with its error', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    await run(QueueMemory.create().configure({ jobTimeoutMs: 1000 }).attach(), kind);
    assert.equal(seen[0]?.call?.aborted, false);
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(seen[0].call.aborted, true);
    assert.ok(seen[0].call.reason instanceof HandlerTimeoutError);
    assert.equal(seen[0].job.reason, seen[0].call.reason);
  });

  test('[queue-t376] the outgoing calls of a job end when its lease is lost; the signal is let go once the handler ended', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    const queue = LeasedQueue.leased().configure({ jobTimeoutMs: 60_000 }).attach();
    await run(queue, kind);
    const lost = new QueueUnavailableError({ connection: 'main', op: 'lock' });
    queue.lease.abort(lost);
    await vi.advanceTimersByTimeAsync(0);
    assert.equal(seen[0]?.call?.reason, lost);
    assert.equal(seen[0].job.reason, lost);

    // A job that ended before: neither its timeout nor its lease reaches what it left behind.
    ended.resolve(undefined);
    await queue.close();
    queues.$testReset();
    workers.$testReset();
    seen.length = 0;
    const next = LeasedQueue.leased().configure({ jobTimeoutMs: 1000 }).attach();
    const { signal } = next.lease;
    const added = vi.spyOn(signal, 'addEventListener');
    const removed = vi.spyOn(signal, 'removeEventListener');
    await run(next, kind);
    await vi.advanceTimersByTimeAsync(10);
    next.lease.abort(lost);
    await vi.advanceTimersByTimeAsync(5000);
    assert.equal(seen[0].call.aborted, false);
    assert.equal(removed.mock.calls.length, added.mock.calls.length);
  });

  test('[queue-t377] a stop of the worker cuts no outgoing call, also after the grace; the timeout of the job still does', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    const queue = QueueMemory.create()
      .configure({ jobTimeoutMs: 10_000, jobGraceMs: 500 })
      .attach();
    await run(queue, kind);
    const closing = queue.close();
    await vi.advanceTimersByTimeAsync(600);
    await closing;
    assert.equal(seen[0]?.job.aborted, true);
    assert.equal(seen[0].call?.aborted, false);
    // The process may live on (a worker stopped alone): the job's time still ends its calls.
    await vi.advanceTimersByTimeAsync(10_000);
    assert.ok(seen[0].call.reason instanceof HandlerTimeoutError);
  });

  test('[queue-t378] a handler that ends after the stop lets its call signal go, with its timer and listeners', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    const queue = LeasedQueue.leased()
      .configure({ jobTimeoutMs: 10_000, jobGraceMs: 500 })
      .attach();
    const added = vi.spyOn(queue.lease.signal, 'addEventListener');
    const removed = vi.spyOn(queue.lease.signal, 'removeEventListener');
    await run(queue, kind);
    const closing = queue.close();
    await vi.advanceTimersByTimeAsync(600);
    await closing;
    ended.resolve(undefined);
    await vi.advanceTimersByTimeAsync(0);
    assert.equal(vi.getTimerCount(), 0);
    assert.ok(added.mock.calls.length > 0);
    assert.equal(removed.mock.calls.length, added.mock.calls.length);
    queue.lease.abort(new QueueUnavailableError({ connection: 'main', op: 'lock' }));
    await vi.advanceTimersByTimeAsync(20_000);
    assert.equal(seen[0]?.call?.aborted, false);
  });

  test('[queue-t379] a lease the driver drops because its worker stops cuts no outgoing call', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    const queue = LeasedQueue.leased().configure({ jobTimeoutMs: 60_000 }).attach();
    queue.isStopped = true;
    await run(queue, kind);
    const stopped = new QueueUnavailableError({ connection: 'main', op: 'stop' });
    queue.lease.abort(stopped);
    await vi.advanceTimersByTimeAsync(0);
    assert.equal(seen[0]?.job.reason, stopped);
    assert.equal(seen[0].call?.aborted, false);
  });
});
