import { afterEach, describe, expect, it } from 'vitest';
import { asl, defineAslRules, DeveloperError, logger } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MAX_PRIORITY, queues, QueueSetup, QueueUnavailableError } from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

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
  it('[5.1.1] a queue is <domain>.<command> in kebab-case', async () => {
    const queue = await open();
    for (const name of ['emails', 'Emails.send', 'emails.send_welcome', 'emails.*']) {
      expect(await testTool.rejectionCodeOf(() => queue.add(name, { data: {} })), name).toBe(
        'leyyo.queue.invalid-queue',
      );
    }
    expect(await testTool.rejectionCodeOf(() => queue.getJob('emails', '1'))).toBe(
      'leyyo.queue.invalid-queue',
    );
  });

  it('[5.1.2] the connection writes its own headers', async () => {
    const queue = await open();
    expect(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: {}, headers: { 'Correlation-Id': 'x' } }),
      ),
    ).toBe('leyyo.queue.reserved-header');
  });

  it('[5.1.3] delays, priorities, retries and concurrency are counts', async () => {
    const queue = await open();
    const add = (options: object): Promise<string> =>
      queue.add('emails.send-welcome', { data: {}, ...options });
    expect(await testTool.rejectionCodeOf(() => add({ delayMs: -1 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await testTool.rejectionCodeOf(() => add({ priority: MAX_PRIORITY + 1 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await testTool.rejectionCodeOf(() => add({ retries: 0.5 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await testTool.rejectionCodeOf(() => add({ key: '' }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await testTool.rejectionCodeOf(() => add({ key: 'k'.repeat(256) }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(
      await testTool.rejectionCodeOf(() =>
        queue.process({
          queue: 'emails.send-welcome',
          handler: () => Promise.resolve(),
          concurrency: 0,
        }),
      ),
    ).toBe('leyyo.queue.invalid-options');
    expect(await queue.addMany('emails.send-welcome', [])).toEqual([]);
  });

  it('[5.1.4] a closed connection takes nothing', async () => {
    const queue = await open();
    await queue.close();
    await expect(queue.add('emails.send-welcome', { data: {} })).rejects.toBeInstanceOf(
      QueueUnavailableError,
    );
    await expect(queue.ping()).rejects.toBeInstanceOf(QueueUnavailableError);
  });
});

describe('[5.2] retries', () => {
  it('[5.2.1] the connection gives the default tries, a job its own', async () => {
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
    expect(runs.filter((r) => r === 'default')).toHaveLength(1);
    expect(runs.filter((r) => r === 'own')).toHaveLength(2);
  });

  it('[5.2.2] with backoff the wait doubles before each further try', async () => {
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
    expect(queue.native.get(id)?.state).toBe('failed');
    const [first = 0, second = 0, third = 0] = times;
    expect(second - first).toBeGreaterThanOrEqual(55);
    expect(third - second).toBeGreaterThanOrEqual(115);
  });
});

describe('[5.3] progress', () => {
  it('[5.3.1] a progress is from 0 to 100', async () => {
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
    expect(codes).toEqual(['leyyo.queue.invalid-progress']);
    expect((await queue.getJob('emails.send-welcome', id))?.state).toBe('completed');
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
  it('[5.4.1] a priority and a job state are refused', async () => {
    const queue = PlainQueue.create('plain').configure({}).attach();
    await queue.connect();
    expect(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: {}, priority: 1 }),
      ),
    ).toBe('leyyo.queue.no-priority');
    const id = await queue.add('emails.send-welcome', { data: {}, priority: 0 });
    expect(await testTool.rejectionCodeOf(() => queue.getJob('emails.send-welcome', id))).toBe(
      'leyyo.queue.no-job-state',
    );
    expect(
      await testTool.rejectionCodeOf(() =>
        queue.add('emails.send-welcome', { data: {}, key: 'k' }),
      ),
    ).toBe('leyyo.queue.no-unique-key');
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
  it('[5.5.1] a debounce needs a key, a wait, and neither a throttle nor a delay', async () => {
    const queue = DebounceQueue.create('debounce').configure({}).attach();
    await queue.connect();
    const add = (options: object): Promise<string> =>
      queue.add('products.reindex', { data: {}, ...options });
    expect(await testTool.rejectionCodeOf(() => add({ debounceMs: 100 }))).toBe(
      'leyyo.queue.debounce-without-key',
    );
    expect(
      await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 100, throttleMs: 100 })),
    ).toBe('leyyo.queue.debounce-with-throttle');
    expect(await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 0 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 1.5 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(
      await testTool.rejectionCodeOf(() => add({ key: 'k', debounceMs: 100, delayMs: 10 })),
    ).toBe('leyyo.queue.invalid-options');
    expect(
      await testTool.rejectionCodeOf(() =>
        queue.addFlow([
          { queue: 'products.reindex', ref: 'a', data: {}, debounceMs: 100 } as never,
        ]),
      ),
    ).toBe('leyyo.queue.invalid-flow');
  });

  it('[5.5.2] a driver without debounce refuses it', async () => {
    const queue = await open();
    expect(
      await testTool.rejectionCodeOf(() =>
        queue.add('products.reindex', { data: {}, key: 'k', debounceMs: 100 }),
      ),
    ).toBe('leyyo.queue.no-debounce');
  });
});

describe('[5.6] what a worker takes from a job', () => {
  const tenant = defineAslRules<{ tenantId: string }>('test.queue.Tenant', {
    tenantId: { type: 'text', propagate: true },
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
    expect(job?.wire.headers['baggage']).toBe('test.queue.Tenant.tenantId=%22t-7%22');
    return seen;
  }

  it('[5.6.1] with isBaggageTrusted the propagated context fields reach the worker', async () => {
    expect(await seenTenant(true)).toEqual(['t-7']);
  });

  it('[5.6.2] without isBaggageTrusted the baggage header is written but never read', async () => {
    expect(await seenTenant()).toEqual([undefined]);
    queues.$testReset();
    expect(await seenTenant(false)).toEqual([undefined]);
  });

  it('[5.6.3] a job that is not JSON is logged with its size, never its payload', async () => {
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
    expect(calls).toBe(0);
    const line = lines.find((l) => l.message === 'a job is not JSON');
    expect(line?.fields).toEqual({
      queue: 'emails.send-welcome',
      jobId: id,
      error: 'SyntaxError',
      sizeBytes: value.length,
    });
    expect(JSON.stringify(lines)).not.toContain('s3cr3t');
    logger.$testReset();
  });
});

describe('[5.7] job timeout', () => {
  it('[5.7.1] a try that runs longer than jobTimeoutMs fails with HandlerTimeoutError', async () => {
    logger.$testReset();
    const lines = logger.$testCapture();
    const queue = QueueMemory.create('slow').configure({ jobTimeoutMs: 1000 }).attach();
    await queue.connect();
    const id = await queue.add('emails.send-slow', { data: {}, retries: 0 });
    const processor = await queue.process({
      queue: 'emails.send-slow',
      handler: () => new Promise<void>(() => undefined),
    });
    for (let tries = 0; tries < 300 && queue.native.get(id)?.state !== 'failed'; tries++) {
      await testTool.settle(10);
    }
    expect(queue.native.get(id)?.state).toBe('failed');
    const line = lines.find((l) => l.message === 'a job failed');
    expect(JSON.stringify(line)).toContain('HandlerTimeoutError');
    await processor.stop();
    logger.$testReset();
  });

  it('[5.7.2] a jobTimeoutMs under a second or over a day is refused', () => {
    for (const jobTimeoutMs of [999, 86_400_001, 1.5]) {
      expect(() => QueueMemory.create('bad').configure({ jobTimeoutMs }).attach()).toThrow(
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
  expect(check()).toBe(true);
}
