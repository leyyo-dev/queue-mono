import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError } from '@leyyo/core';
import { MAX_PRIORITY, queues, QueueSetup, QueueUnavailableError } from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

/** A connected memory queue. */
async function open(name = 'main', retries?: number): Promise<QueueMemory> {
  const setup = QueueMemory.create(name);
  const queue = setup.configure(retries === undefined ? {} : { retries }).attach();
  await queue.connect();
  return queue;
}

/** The key of the developer error a call rejects with. */
async function codeOf(call: () => Promise<unknown>): Promise<string | undefined> {
  try {
    await call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

afterEach(() => {
  queues.$testReset();
});

describe('[5.1] checks', () => {
  it('[5.1.1] a queue is <domain>.<command> in kebab-case', async () => {
    const queue = await open();
    for (const name of ['emails', 'Emails.send', 'emails.send_welcome', 'emails.*']) {
      expect(await codeOf(() => queue.add(name, { data: {} })), name).toBe(
        'leyyo.queue.invalid-queue',
      );
    }
    expect(await codeOf(() => queue.getJob('emails', '1'))).toBe('leyyo.queue.invalid-queue');
  });

  it('[5.1.2] the connection writes its own headers', async () => {
    const queue = await open();
    expect(
      await codeOf(() =>
        queue.add('emails.send-welcome', { data: {}, headers: { 'Correlation-Id': 'x' } }),
      ),
    ).toBe('leyyo.queue.reserved-header');
  });

  it('[5.1.3] delays, priorities, retries and concurrency are counts', async () => {
    const queue = await open();
    const add = (options: object): Promise<string> =>
      queue.add('emails.send-welcome', { data: {}, ...options });
    expect(await codeOf(() => add({ delayMs: -1 }))).toBe('leyyo.queue.invalid-options');
    expect(await codeOf(() => add({ priority: MAX_PRIORITY + 1 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await codeOf(() => add({ retries: 0.5 }))).toBe('leyyo.queue.invalid-options');
    expect(await codeOf(() => add({ key: '' }))).toBe('leyyo.queue.invalid-options');
    expect(await codeOf(() => add({ key: 'k'.repeat(256) }))).toBe('leyyo.queue.invalid-options');
    expect(
      await codeOf(() =>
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
    await new Promise((resolve) => setTimeout(resolve, 50));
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
    await new Promise((resolve) => setTimeout(resolve, 400));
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
        codes.push(await codeOf(() => job.progress(101)));
      },
    });
    const id = await queue.add('emails.send-welcome', { data: {} });
    await new Promise((resolve) => setTimeout(resolve, 20));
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
    expect(await codeOf(() => queue.add('emails.send-welcome', { data: {}, priority: 1 }))).toBe(
      'leyyo.queue.no-priority',
    );
    const id = await queue.add('emails.send-welcome', { data: {}, priority: 0 });
    expect(await codeOf(() => queue.getJob('emails.send-welcome', id))).toBe(
      'leyyo.queue.no-job-state',
    );
    expect(await codeOf(() => queue.add('emails.send-welcome', { data: {}, key: 'k' }))).toBe(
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
  it('[5.5.1] a debounce needs a key, a wait, and neither a throttle nor a delay', async () => {
    const queue = DebounceQueue.create('debounce').configure({}).attach();
    await queue.connect();
    const add = (options: object): Promise<string> =>
      queue.add('products.reindex', { data: {}, ...options });
    expect(await codeOf(() => add({ debounceMs: 100 }))).toBe('leyyo.queue.debounce-without-key');
    expect(await codeOf(() => add({ key: 'k', debounceMs: 100, throttleMs: 100 }))).toBe(
      'leyyo.queue.debounce-with-throttle',
    );
    expect(await codeOf(() => add({ key: 'k', debounceMs: 0 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await codeOf(() => add({ key: 'k', debounceMs: 1.5 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(await codeOf(() => add({ key: 'k', debounceMs: 100, delayMs: 10 }))).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(
      await codeOf(() =>
        queue.addFlow([
          { queue: 'products.reindex', ref: 'a', data: {}, debounceMs: 100 } as never,
        ]),
      ),
    ).toBe('leyyo.queue.invalid-flow');
  });

  it('[5.5.2] a driver without debounce refuses it', async () => {
    const queue = await open();
    expect(
      await codeOf(() => queue.add('products.reindex', { data: {}, key: 'k', debounceMs: 100 })),
    ).toBe('leyyo.queue.no-debounce');
  });
});
