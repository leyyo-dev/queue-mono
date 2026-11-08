import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { queues, QueueHost } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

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
  it('[3.1.1] finds an attached connection by its name, `main` without one', () => {
    const main = QueueMemory.create('jobs').configure({}).attach();
    const unnamed = QueueMemory.create().configure({}).attach();
    expect(unnamed.name).toBe('main');
    expect(queues.get('jobs')).toBe(main);
    expect(queues.get()).toBe(unnamed);
    expect(queues.find('other')).toBeUndefined();
    expect(queues.list()).toEqual([main, unnamed]);
  });

  it('[3.1.2] get throws for a missing name', () => {
    expect(codeOf(() => queues.get('other'))).toBe('leyyo.queue.not-found');
  });

  it('[3.1.3] refuses a second connection of the same name', () => {
    QueueMemory.create('main').configure({}).attach();
    expect(codeOf(() => QueueMemory.create('main').configure({}).attach())).toBe(
      'leyyo.queue.duplicate-name',
    );
  });
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once and a setup is attached once', () => {
    const setup = QueueMemory.create('a').configure({ retries: 1 });
    expect(codeOf(() => setup.configure({ retries: 2 }))).toBe('leyyo.queue.repeated-option');
    setup.attach();
    expect(codeOf(() => setup.attach())).toBe('leyyo.queue.attached');
  });

  it('[3.2.2] checks the name and the options', () => {
    expect(codeOf(() => QueueMemory.create('Main').configure({}).attach())).toBe(
      'leyyo.queue.invalid-name',
    );
    expect(codeOf(() => QueueMemory.create('b').configure({ retries: -1 }).attach())).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(codeOf(() => QueueMemory.create('c').configure({ retryDelayMs: 1.5 }).attach())).toBe(
      'leyyo.queue.invalid-options',
    );
  });
});

describe('[3.3] host', () => {
  it('[3.3.1] opens every connection at bootstrap and closes them at shutdown', async () => {
    const one = QueueMemory.create('one').configure({}).attach();
    const two = QueueMemory.create('two').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    expect([one.isConnected, two.isConnected]).toEqual([true, true]);
    await host.close();
    expect([one.isConnected, two.isConnected]).toEqual([false, false]);
  });

  it('[3.3.2] a setup left without attach() and its options stops the bootstrap', async () => {
    QueueMemory.create('lost');
    await expect(new QueueHost().connect()).rejects.toThrow(DeveloperError);
  });
});

describe('[3.4] stereotype', () => {
  it('[3.4.1] an attached connection is a `queue` with its driver as the sub-kind', () => {
    const main = QueueMemory.create('main').configure({}).attach();
    expect(stereotypes.of(main)?.kind).toBe('queue');
    expect(stereotypes.of(main)?.sub).toBe('memory');
  });
});

describe('[3.5] configure', () => {
  it('[3.5.1] a setup without .configure(...) cannot be attached', () => {
    expect(codeOf(() => QueueMemory.create('bare').attach())).toBe('leyyo.queue.missing-options');
  });

  it('[3.5.2] the memory queue has no config to read', () => {
    expect(codeOf(() => QueueMemory.create('ref').configure('leyyo.x.Config').attach())).toBe(
      'leyyo.queue.no-config',
    );
  });

  it('[3.5.3] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = QueueMemory.create('owned').configure({ retries: 0 }).$leyyo.build();
    expect(queues.find('owned')).toBeUndefined();
    expect(owned.$leyyo.options()).toEqual({ retries: 0 });
    await new QueueHost().connect();
  });
});
