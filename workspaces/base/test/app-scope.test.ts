import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import type { AnyClass } from '@leyyo/core';
import {
  Dispatcher,
  Enqueue,
  enqueued,
  OnJob,
  QueueHost,
  queues,
  Worker,
  workers,
} from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

const ran: string[] = [];

@Worker()
class FirstWorker {
  @OnJob('scopes.run-first')
  run(): Promise<void> {
    ran.push('first');
    return Promise.resolve();
  }
}

@Worker()
class SecondWorker {
  @OnJob('scopes.run-first')
  run(): Promise<void> {
    ran.push('second');
    return Promise.resolve();
  }
}

// Loaded by the test file, but part of no application: its connection is never attached.
@Worker({ connection: 'elsewhere' })
class StrayWorker {
  @OnJob('scopes.run-stray')
  run(): Promise<void> {
    ran.push('stray');
    return Promise.resolve();
  }
}

@Dispatcher({ connection: 'elsewhere' })
class StrayDispatcher {
  @Enqueue('scopes.run-stray')
  add(data: unknown): Promise<string> {
    return enqueued(data);
  }
}

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  queues.$testReset();
  ran.length = 0;
});

/** Starts an application that sees only `classes`, on a fresh memory queue. */
async function start(...classes: AnyClass[]) {
  const queue = QueueMemory.create().configure({}).attach();
  const lifecycle = testTool.lifecycle([QueueHost, ...classes]);
  onTestFinished(async () => {
    await lifecycle.stop();
  });
  await lifecycle.start();
  return { queue, lifecycle };
}

describe('[11.1] handlers of the application', () => {
  test('[11.1.1] workers and dispatchers loaded but not in the application are never started', async () => {
    assert.ok(StrayWorker.name !== '' && StrayDispatcher.name !== '');
    await start(FirstWorker);
    testMatch.same(
      workers.list().map((p) => p.queue),
      ['scopes.run-first'],
    );
  });

  test('[11.1.2] two applications in one process do not share their workers', async () => {
    const first = await start(FirstWorker);
    await first.queue.add('scopes.run-first', { data: {} });
    await testTool.until(() => ran.length === 1);
    await first.lifecycle.stop();
    await workers.stop();
    queues.$testReset();

    const second = await start(SecondWorker);
    await second.queue.add('scopes.run-first', { data: {} });
    await testTool.until(() => ran.length === 2);
    await testTool.settle(20);
    testMatch.same(ran, ['first', 'second']);
  });
});
