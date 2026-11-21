import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { getEventListeners } from 'node:events';
import {
  asl,
  config,
  defineAslRules,
  DeveloperError,
  HandlerTimeoutError,
  logger,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  MAX_PRIORITY,
  queues,
  QueueSetup,
  QueueUnavailableError,
  type Processor,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import { LeasedQueue } from './fixtures/flaky.ts';

/** A connected memory queue. */
async function open(name = 'main', retries?: number): Promise<QueueMemory> {
  const setup = QueueMemory.create(name);
  const queue = setup.configure(retries === undefined ? {} : { retries }).attach();
  await queue.connect();
  return queue;
}

afterEach(() => {
  queues.$testReset();
});

describe('[5.1] checks', () => {
  test('[5.1.1] a queue is <domain>.<command> in kebab-case', async () => {
    const queue = await open();
    for (const name of ['emails', 'Emails.send', 'emails.send_welcome', 'emails.*']) {
      assert.equal(
        await testTool.rejectionCodeOf(() => queue.add(name, { data: {} })),
        'leyyo.queue.invalid-queue',
        name,
      );
    }
    assert.equal(
      await testTool.rejectionCodeOf(() => queue.getJob('emails', '1')),
      'leyyo.queue.invalid-queue',
    );
  });

  test('[5.1.2] the connection writes its own headers', async () => {
    const queue = await open();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: {}, headers: { 'Correlation-Id': 'x' } }),
      ),
      'leyyo.queue.reserved-header',
    );
  });

  test('[5.1.3] delays, priorities, retries and concurrency are counts', async () => {
    const queue = await open();
    const add = (options: object): Promise<string> =>
      queue.add('emails.send-welcome', { data: {}, ...options });
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ delayMs: -1 })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ priority: MAX_PRIORITY + 1 })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ retries: 0.5 })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ key: '' })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ key: 'k'.repeat(256) })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.process({
          queue: 'emails.send-welcome',
          handler: () => Promise.resolve(),
          concurrency: 0,
        }),
      ),
      'leyyo.queue.invalid-options',
    );
    testMatch.same(await queue.addMany('emails.send-welcome', []), []);
  });

  test('[5.1.4] a closed connection takes nothing', async () => {
    const queue = await open();
    await queue.close();
    await assert.rejects(queue.add('emails.send-welcome', { data: {} }), QueueUnavailableError);
    await assert.rejects(queue.ping(), QueueUnavailableError);
  });
});

describe('[5.2] retries', () => {
  test('[5.2.1] the connection gives the default tries, a job its own', async () => {
    const queue = await open('main', 0);
    const runs: string[] = [];
    await queue.process<string>({
      queue: 'emails.send-welcome',
      handler: (job) => {
        runs.push(job.data);
        return Promise.reject(new Error('down'));
      },
    });
    await queue.add('emails.send-welcome', { data: 'default' });
    await queue.add('emails.send-welcome', { data: 'own', retries: 1, retryDelayMs: 0 });
    await testTool.settle(50);
    assert.equal(runs.filter((r) => r === 'default').length, 1);
    assert.equal(runs.filter((r) => r === 'own').length, 2);
  });

  test('[5.2.2] with backoff the wait doubles before each further try', async () => {
    const queue = await open();
    const times: number[] = [];
    await queue.process({
      queue: 'emails.send-welcome',
      handler: () => {
        times.push(Date.now());
        return Promise.reject(new Error('down'));
      },
    });
    const id = await queue.add('emails.send-welcome', {
      data: {},
      retries: 2,
      retryDelayMs: 60,
      isBackoff: true,
    });
    await testTool.settle(400);
    assert.equal(queue.native.get(id)?.state, 'failed');
    const [first = 0, second = 0, third = 0] = times;
    assert.ok(second - first >= 55);
    assert.ok(third - second >= 115);
  });
});

describe('[5.3] progress', () => {
  test('[5.3.1] a progress is from 0 to 100', async () => {
    const queue = await open();
    const codes: (string | undefined)[] = [];
    await queue.process({
      queue: 'emails.send-welcome',
      handler: async (job) => {
        codes.push(await testTool.rejectionCodeOf(() => job.progress(101)));
      },
    });
    const id = await queue.add('emails.send-welcome', { data: {} });
    await testTool.settle(20);
    testMatch.same(codes, ['leyyo.queue.invalid-progress']);
    assert.equal((await queue.getJob('emails.send-welcome', id))?.state, 'completed');
  });
});

/** A memory queue without priorities and job states, as some systems are. */
class PlainQueue extends QueueMemory {
  override readonly hasPriority: boolean = false;
  override readonly hasJobState: boolean = false;
  override readonly hasUniqueKey: boolean = false;

  static override create(name?: string): QueueSetup<PlainQueue, QueueMemoryOptions> {
    return new QueueSetup<PlainQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new PlainQueue(n, settings),
      undefined,
    );
  }
}

describe('[5.4] what a driver cannot do', () => {
  test('[5.4.1] a priority and a job state are refused', async () => {
    const queue = PlainQueue.create('plain').configure({}).attach();
    await queue.connect();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: {}, priority: 1 }),
      ),
      'leyyo.queue.no-priority',
    );
    const id = await queue.add('emails.send-welcome', { data: {}, priority: 0 });
    assert.equal(
      await testTool.rejectionCodeOf(() => queue.getJob('emails.send-welcome', id)),
      'leyyo.queue.no-job-state',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: {}, key: 'k' }),
      ),
      'leyyo.queue.no-unique-key',
    );
  });
});

/** A memory queue that says it debounces, to check what the base refuses before a driver runs. */
class DebounceQueue extends QueueMemory {
  override readonly hasDebounce: boolean = true;
  override readonly hasKeyWindows: boolean = true;
  override readonly hasFlows: boolean = true;

  static override create(name?: string): QueueSetup<DebounceQueue, QueueMemoryOptions> {
    return new QueueSetup<DebounceQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new DebounceQueue(n, settings),
      undefined,
    );
  }
}

describe('[5.5] debounce', () => {
  test('[5.5.1] a debounce needs a key, a wait, and neither a throttle nor a delay', async () => {
    const queue = DebounceQueue.create('debounce').configure({}).attach();
    await queue.connect();
    const add = (options: object): Promise<string> =>
      queue.add('products.reindex', { data: {}, ...options });
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ debounceMs: 100 })),
      'leyyo.queue.debounce-without-key',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 100, throttleMs: 100 })),
      'leyyo.queue.debounce-with-throttle',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 0 })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 1.5 })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 100, delayMs: 10 })),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.addFlow([
          { queue: 'products.reindex', ref: 'a', data: {}, debounceMs: 100 } as never,
        ]),
      ),
      'leyyo.queue.invalid-flow',
    );
  });

  test('[5.5.2] a driver without debounce refuses it', async () => {
    const queue = await open();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('products.reindex', { data: {}, key: 'k', debounceMs: 100 }),
      ),
      'leyyo.queue.no-debounce',
    );
  });
});

describe('[5.6] what a worker takes from a job', () => {
  const tenant = defineAslRules<{ tenantId: string }>('test.queue.Tenant', {
    tenantId: { type: 'leyyo.core.PlainText', propagate: true },
  });

  /** The tenant a worker sees for a job added in a context with `t-7`. */
  async function seenTenant(isBaggageTrusted?: boolean): Promise<(string | undefined)[]> {
    const queue = QueueMemory.create('main')
      .configure(isBaggageTrusted === undefined ? {} : { isBaggageTrusted })
      .attach();
    await queue.connect();
    const seen: (string | undefined)[] = [];
    let isDone = false;
    const processor = await queue.process({
      queue: 'emails.send-welcome',
      handler: () => {
        seen.push(tenant.tenantId);
        isDone = true;
        return Promise.resolve();
      },
    });
    await asl.run('test', async () => {
      tenant.set('tenantId', 't-7');
      await queue.add('emails.send-welcome', { data: {} });
    });
    await until(() => isDone);
    await processor.stop();
    const [job] = queue.native.values();
    assert.equal(job?.wire.headers['baggage'], 'test.queue.Tenant.tenantId=%22t-7%22');
    return seen;
  }

  test('[5.6.1] with isBaggageTrusted the propagated context fields reach the worker', async () => {
    testMatch.same(await seenTenant(true), ['t-7']);
  });

  test('[5.6.2] without isBaggageTrusted the baggage header is written but never read', async () => {
    testMatch.same(await seenTenant(), [undefined]);
    queues.$testReset();
    testMatch.same(await seenTenant(false), [undefined]);
  });

  test('[5.6.3] a job that is not JSON is logged with its size, never its payload', async () => {
    logger.$testReset();
    const lines = logger.$testCapture();
    const queue = await open();
    const id = await queue.add('emails.send-welcome', { data: {}, retries: 0 });
    const value = '{"token":"s3cr3t-value"';
    const job = queue.native.get(id) as unknown as { wire: object };
    job.wire = { ...job.wire, value };
    let calls = 0;
    const processor = await queue.process({
      queue: 'emails.send-welcome',
      handler: () => {
        calls++;
        return Promise.resolve();
      },
    });
    await until(() => queue.native.get(id)?.state === 'failed');
    await processor.stop();
    assert.equal(calls, 0);
    const line = lines.find((l) => l.message === 'a job is not JSON');
    testMatch.same(line?.fields, {
      driver: 'memory',
      queue: 'emails.send-welcome',
      jobId: id,
      error: 'SyntaxError',
      sizeBytes: value.length,
    });
    assert.ok(!JSON.stringify(lines).includes('s3cr3t'));
    logger.$testReset();
  });

  test('[5.6.4] without a setting of the connection, PROPAGATION_TRUSTED_KINDS decides by the worker kind', async () => {
    const load = (kinds: string): void => {
      config.$testReset();
      config.load({ sources: [testTool.source({ PROPAGATION_TRUSTED_KINDS: kinds }, 'env')] });
    };
    try {
      load('grpc;event');
      testMatch.same(await seenTenant(), ['t-7']);
      queues.$testReset();
      // The connection's own setting wins over the list.
      testMatch.same(await seenTenant(false), [undefined]);
      queues.$testReset();
      load('grpc');
      testMatch.same(await seenTenant(), [undefined]);
    } finally {
      config.$testReset();
    }
  });
});

describe('[5.7] job timeout', () => {
  test('[5.7.1] a try that runs longer than jobTimeoutMs fails with HandlerTimeoutError', async () => {
    logger.$testReset();
    const lines = logger.$testCapture();
    const queue = QueueMemory.create('slow').configure({ jobTimeoutMs: 1000 }).attach();
    await queue.connect();
    const id = await queue.add('emails.send-slow', { data: {}, retries: 0 });
    const processor = await queue.process({
      queue: 'emails.send-slow',
      // It honours its signal, so it ends within the grace and the timeout is its failure.
      handler: (job) =>
        new Promise<void>((_resolve, reject) => {
          job.signal.addEventListener('abort', () => {
            reject(job.signal.reason as Error);
          });
        }),
    });
    for (let tries = 0; tries < 300 && queue.native.get(id)?.state !== 'failed'; tries++) {
      await testTool.settle(10);
    }
    assert.equal(queue.native.get(id)?.state, 'failed');
    const line = lines.find((l) => l.message === 'a job failed');
    assert.ok(JSON.stringify(line).includes('HandlerTimeoutError'));
    await processor.stop();
    logger.$testReset();
  });

  test('[5.7.2] a jobTimeoutMs under a second or over a day is refused', () => {
    for (const jobTimeoutMs of [999, 86_400_001, 1.5]) {
      assert.throws(
        () => QueueMemory.create('bad').configure({ jobTimeoutMs }).attach(),
        DeveloperError,
      );
      queues.$testReset();
    }
  });
});

/** Waits until `check` holds, at most a second. */
async function until(check: () => boolean): Promise<void> {
  for (let tries = 0; tries < 100 && !check(); tries++) {
    await testTool.settle(10);
  }
  assert.equal(check(), true);
}

describe('[5.8] timed-out jobs', () => {
  afterEach(() => {
    vi.useRealTimers();
    logger.$testReset();
  });

  /** A memory queue and a handler that ignores its signal; `finish` ends its runs. */
  async function stuck(options: { jobGraceMs?: number; concurrency?: number } = {}): Promise<{
    readonly queue: QueueMemory;
    readonly id: string;
    readonly processor: Processor;
    readonly runs: { tries: number; running: number; most: number; signals: AbortSignal[] };
    readonly finish: () => void;
  }> {
    const queue = QueueMemory.create('stuck')
      .configure({
        jobTimeoutMs: 1000,
        ...(options.jobGraceMs === undefined ? {} : { jobGraceMs: options.jobGraceMs }),
      })
      .attach();
    await queue.connect();
    const id = await queue.add('emails.send-stuck', { data: {}, retries: 2, retryDelayMs: 0 });
    const runs = { tries: 0, running: 0, most: 0, signals: [] as AbortSignal[] };
    const ends: (() => void)[] = [];
    const processor = await queue.process({
      queue: 'emails.send-stuck',
      concurrency: options.concurrency ?? 1,
      handler: (job) => {
        runs.tries++;
        runs.running++;
        runs.most = Math.max(runs.most, runs.running);
        runs.signals.push(job.signal);
        return new Promise<void>((resolve) => {
          ends.push(() => {
            runs.running--;
            resolve();
          });
        });
      },
    });
    return {
      queue,
      id,
      processor,
      runs,
      finish: () => {
        ends.splice(0).forEach((end) => {
          end();
        });
      },
    };
  }

  test('[5.8.1] a timed-out try is aborted and keeps its job for the grace; then it is given back', async () => {
    vi.useFakeTimers();
    const lines = logger.$testCapture();
    const { queue, id, processor, runs, finish } = await stuck({ jobGraceMs: 500, concurrency: 2 });
    await vi.advanceTimersByTimeAsync(1200);
    // Timed out and aborted, but still within its grace: the job is not given back yet.
    assert.equal(runs.signals[0]?.aborted, true);
    assert.ok(runs.signals[0].reason instanceof HandlerTimeoutError);
    assert.equal(queue.native.get(id)?.state, 'active');
    assert.equal(runs.tries, 1);
    await vi.advanceTimersByTimeAsync(400);
    assert.equal(
      lines.some((l) => l.message.startsWith('a timed-out job did not end within its grace')),
      true,
    );
    assert.equal(queue.native.get(id)?.attempts, 2);
    finish();
    await processor.stop();
    finish();
  });

  test('[5.8.2] with one slot the next job waits until the timed-out try ended', async () => {
    vi.useFakeTimers();
    const { queue, id, processor, runs, finish } = await stuck({ jobGraceMs: 500 });
    await vi.advanceTimersByTimeAsync(10_000);
    // Given back after the grace, but the slot is still taken by the running try.
    assert.equal(runs.tries, 1);
    assert.equal(queue.native.get(id)?.state, 'waiting');
    finish();
    await vi.advanceTimersByTimeAsync(100);
    assert.equal(runs.tries, 2);
    assert.equal(runs.most, 1);
    finish();
    await processor.stop();
  });

  test('[5.8.3] a try that honours its signal ends within the grace and is tried again', async () => {
    vi.useFakeTimers();
    const queue = QueueMemory.create('honoured').configure({ jobTimeoutMs: 1000 }).attach();
    await queue.connect();
    const id = await queue.add('emails.send-honoured', { data: {}, retries: 1, retryDelayMs: 0 });
    let tries = 0;
    let running = 0;
    let most = 0;
    const processor = await queue.process({
      queue: 'emails.send-honoured',
      concurrency: 5,
      handler: (job) => {
        tries++;
        running++;
        most = Math.max(most, running);
        return new Promise<void>((_resolve, reject) => {
          job.signal.addEventListener('abort', () => {
            running--;
            reject(job.signal.reason as Error);
          });
        });
      },
    });
    await vi.advanceTimersByTimeAsync(10_000);
    assert.equal(tries, 2);
    assert.equal(most, 1);
    assert.equal(queue.native.get(id)?.state, 'failed');
    await processor.stop();
  });

  test('[5.8.4] a stop does not wait for a try that ignores its signal', async () => {
    vi.useFakeTimers();
    const { processor, finish } = await stuck({ jobGraceMs: 500 });
    await vi.advanceTimersByTimeAsync(10_000);
    let isStopped = false;
    void processor.stop().then(() => {
      isStopped = true;
    });
    await vi.advanceTimersByTimeAsync(10);
    assert.equal(isStopped, true);
    finish();
  });

  test('[5.8.5] a jobGraceMs out of its limits is refused', () => {
    for (const jobGraceMs of [-1, 3_600_001, 1.5]) {
      assert.throws(
        () => QueueMemory.create('bad').configure({ jobGraceMs }).attach(),
        DeveloperError,
      );
      queues.$testReset();
    }
  });

  test('[5.8.6] a try that ended after its grace leaves no listener on the signal of its worker', async () => {
    vi.useFakeTimers();
    // Calls through: it only records on which targets 'abort' listeners were added.
    const spy = vi.spyOn(EventTarget.prototype, 'addEventListener');
    try {
      const { processor, runs, finish } = await stuck({ jobGraceMs: 500 });
      for (let round = 0; round < 3; round++) {
        await vi.advanceTimersByTimeAsync(10_000);
        finish();
        await vi.advanceTimersByTimeAsync(100);
      }
      assert.equal(runs.tries, 3);
      // The worker's own signal got one listener per overrun; every one left with its try.
      const added = new Map<EventTarget, number>();
      spy.mock.calls.forEach(([type], index) => {
        const target = spy.mock.contexts[index] as EventTarget;
        if (type === 'abort') {
          added.set(target, (added.get(target) ?? 0) + 1);
        }
      });
      const worker = [...added].filter(
        ([target, count]) => count >= 3 && !runs.signals.includes(target as AbortSignal),
      );
      assert.equal(worker.length, 1);
      assert.equal(getEventListeners(worker[0]?.[0] as AbortSignal, 'abort').length, 0);
      await processor.stop();
    } finally {
      spy.mockRestore();
    }
  });

  test('[5.8.7] a job whose lease the driver lost has its handler aborted and fails at once, not at its timeout', async () => {
    const queue = LeasedQueue.leased('leased').configure({ jobTimeoutMs: 60_000 }).attach();
    await queue.connect();
    const id = await queue.add('emails.send-leased', { data: {}, retries: 0 });
    const reasons: unknown[] = [];
    const processor = await queue.process({
      queue: 'emails.send-leased',
      concurrency: 1,
      handler: (job) =>
        new Promise<void>((_resolve, reject) => {
          job.signal.addEventListener('abort', () => {
            reasons.push(job.signal.reason as unknown);
            reject(job.signal.reason as Error);
          });
          queue.lease.abort(new QueueUnavailableError({ queue: 'leased', op: 'lock' }));
        }),
    });
    await testTool.settle(50);
    assert.equal(reasons.length, 1);
    assert.ok(reasons[0] instanceof QueueUnavailableError);
    assert.equal(queue.native.get(id)?.state, 'failed');
    await processor.stop();
  });
});

describe('[5.9] data versions', () => {
  test('[5.9.1] add refuses a data version that is not a positive integer', async () => {
    const queue = await open();
    for (const dataVersion of [0, -1, 1.5, Number.NaN]) {
      await assert.rejects(
        queue.add('emails.send-welcome', { data: {}, dataVersion }),
        testMatch.error({ code: 'leyyo.queue.invalid-data-version' }),
      );
    }
  });

  test('[5.9.2] a job with an invalid data-version fails at once; a missing one is 1', async () => {
    logger.$testReset();
    const lines = logger.$testCapture();
    const queue = await open();
    const bad = await queue.add('emails.send-welcome', { data: 'bad', retries: 3 });
    const none = await queue.add('emails.send-welcome', { data: 'none' });
    const job = queue.native.get(bad) as unknown as { wire: { headers: Record<string, string> } };
    job.wire = { ...job.wire, headers: { ...job.wire.headers, 'data-version': 'NaN' } };
    const other = queue.native.get(none) as unknown as {
      wire: { headers: Record<string, string> };
    };
    const headers = Object.fromEntries(
      Object.entries(other.wire.headers).filter(([name]) => name !== 'data-version'),
    );
    other.wire = { ...other.wire, headers };
    const got: [unknown, number][] = [];
    const processor = await queue.process({
      queue: 'emails.send-welcome',
      handler: (j) => {
        got.push([j.data, j.dataVersion]);
        return Promise.resolve();
      },
    });
    await until(() => queue.native.get(bad)?.state === 'failed' && got.length === 1);
    await processor.stop();
    testMatch.same(got, [['none', 1]]);
    assert.equal(queue.native.get(bad)?.attempts, 1);
    assert.equal(
      lines.some((l) => l.message === 'a job with an invalid data-version fails'),
      true,
    );
    logger.$testReset();
  });
});

describe('[5.10] defaults', () => {
  test('[5.10.1] the grace of a timed-out job is 5 % of its timeout by default, at least a second', () => {
    const graceOf = (jobTimeoutMs: number): number =>
      (
        QueueMemory.create(`grace-${String(jobTimeoutMs)}`)
          .configure({ jobTimeoutMs })
          .attach() as unknown as { jobGraceMs(): number }
      ).jobGraceMs();
    assert.equal(graceOf(900_000), 45_000);
    assert.equal(graceOf(10_000), 1000);
  });
});
