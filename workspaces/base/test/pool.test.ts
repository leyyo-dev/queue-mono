import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues, QueueHost } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: QueueHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(() => {
  queues.$testReset();
});

describe('setup', () => {
  test('[queue-t97] each setup method is called once', () => {
    const setup = QueueMemory.create('a').configure({ retries: 1 });
    assert.equal(
      testTool.codeOf(() => setup.configure({ retries: 2 })),
      'leyyo.core.setup.repeated-option',
    );
  });

  test('[queue-t98] checks the options', () => {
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

describe('stereotype', () => {
  test('[queue-t99] an attached connection is a `queue` with its driver as the sub-kind', () => {
    const main = QueueMemory.create('main').configure({}).attach();
    assert.equal(stereotypes.of(main)?.kind, 'queue');
    assert.equal(stereotypes.of(main)?.sub, 'memory');
  });
});

describe('configure', () => {
  test('[queue-t100] the memory queue has no config to read', () => {
    assert.equal(
      testTool.codeOf(() => QueueMemory.create('ref').configure('leyyo.x.Config').attach()),
      'leyyo.core.config.no-config',
    );
  });

  test('[queue-t101] $leyyo.build() makes a connection outside the pool', async () => {
    const owned = QueueMemory.create('owned').configure({ retries: 0 }).$leyyo.build();
    assert.equal(queues.find('owned'), undefined);
    testMatch.same(owned.$leyyo.options(), { retries: 0 });
    await startHost(new QueueHost());
  });
});
