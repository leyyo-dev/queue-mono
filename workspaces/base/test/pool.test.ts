import { afterEach, describe, expect, it } from 'vitest';
import { stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { queues, QueueHost } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(() => {
  queues.$testReset();
});

describe('[3.2] setup', () => {
  it('[3.2.1] each setup method is called once', () => {
    const setup = QueueMemory.create('a').configure({ retries: 1 });
    expect(testTool.codeOf(() => setup.configure({ retries: 2 }))).toBe(
      'leyyo.queue.repeated-option',
    );
  });

  it('[3.2.2] checks the options', () => {
    expect(testTool.codeOf(() => QueueMemory.create('b').configure({ retries: -1 }).attach())).toBe(
      'leyyo.queue.invalid-options',
    );
    expect(
      testTool.codeOf(() => QueueMemory.create('c').configure({ retryDelayMs: 1.5 }).attach()),
    ).toBe('leyyo.queue.invalid-options');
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
  it('[3.5.2] the memory queue has no config to read', () => {
    expect(
      testTool.codeOf(() => QueueMemory.create('ref').configure('leyyo.x.Config').attach()),
    ).toBe('leyyo.queue.no-config');
  });

  it('[3.5.3] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = QueueMemory.create('owned').configure({ retries: 0 }).$leyyo.build();
    expect(queues.find('owned')).toBeUndefined();
    expect(owned.$leyyo.options()).toEqual({ retries: 0 });
    await new QueueHost().connect();
  });
});
