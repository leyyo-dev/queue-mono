import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues, QueueHost } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(() => {
  queues.$testReset();
});

describe('[3.2] setup', () => {
  test('[3.2.1] each setup method is called once', () => {
    const setup = QueueMemory.create('a').configure({ retries: 1 });
    assert.equal(
      testTool.codeOf(() => setup.configure({ retries: 2 })),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[3.2.2] checks the options', () => {
    assert.equal(
      testTool.codeOf(() => QueueMemory.create('b').configure({ retries: -1 }).attach()),
      'leyyo.queue.invalid-options',
    );
    assert.equal(
      testTool.codeOf(() => QueueMemory.create('c').configure({ retryDelayMs: 1.5 }).attach()),
      'leyyo.queue.invalid-options',
    );
  });
});

describe('[3.4] stereotype', () => {
  test('[3.4.1] an attached connection is a `queue` with its driver as the sub-kind', () => {
    const main = QueueMemory.create('main').configure({}).attach();
    assert.equal(stereotypes.of(main)?.kind, 'queue');
    assert.equal(stereotypes.of(main)?.sub, 'memory');
  });
});

describe('[3.5] configure', () => {
  test('[3.5.2] the memory queue has no config to read', () => {
    assert.equal(
      testTool.codeOf(() => QueueMemory.create('ref').configure('leyyo.x.Config').attach()),
      'leyyo.queue.no-config',
    );
  });

  test('[3.5.3] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = QueueMemory.create('owned').configure({ retries: 0 }).$leyyo.build();
    assert.equal(queues.find('owned'), undefined);
    testMatch.same(owned.$leyyo.options(), { retries: 0 });
    await new QueueHost().connect();
  });
});
