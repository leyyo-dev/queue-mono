import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { queues, QueueHost } from '@leyyo/queue';
import { MemoryQueue } from '@leyyo/queue/testing';

/** The key of a developer error, or `undefined` for anything else. */
function codeOf(call: () => unknown): string | undefined {
  try {
    call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

afterEach(() => {
  queues.$testReset();
});

describe('[3.1] pool', () => {
  it('[3.1.1] finds an attached connection by its name, `default` without one', () => {
    const main = MemoryQueue.create('main').attach();
    const unnamed = MemoryQueue.create().attach();
    expect(queues.get('main')).toBe(main);
    expect(queues.get()).toBe(unnamed);
    expect(queues.find('other')).toBeUndefined();
    expect(queues.list()).toEqual([main, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => queues.get('other'))).toBe('leyyo.queue.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    MemoryQueue.create('main').attach();
    expect(codeOf(() => MemoryQueue.create('main').attach())).toBe('leyyo.queue.duplicate-name');
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = MemoryQueue.create('a').queue({ retries: 1 });
    expect(codeOf(() => setup.queue({ retries: 2 }))).toBe('leyyo.queue.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.queue.attached');
  });

  it('[3.2.2] checks the name and the options', () => {
    expect(codeOf(() => MemoryQueue.create('Main').attach())).toBe('leyyo.queue.invalid-name');
    expect(codeOf(() => MemoryQueue.create('b').queue({ retries: -1 }).attach())).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(codeOf(() => MemoryQueue.create('c').queue({ retryDelayMs: 1.5 }).attach())).toBe(
      'leyyo.queue.invalid-options',
    );
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = MemoryQueue.create('one').attach();
    const two = MemoryQueue.create('two').attach();
    const host = new QueueHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup never attached stops the bootstrap', async () => {
    MemoryQueue.create('lost');
    await expect(new QueueHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached connection is a `queue` with its driver as the sub-kind', () => {
    const main = MemoryQueue.create('main').attach();
    expect(stereotypes.of(main)?.kind).toBe('queue');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});
