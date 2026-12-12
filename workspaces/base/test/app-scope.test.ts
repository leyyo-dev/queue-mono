import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { Injectable, OnVerify, type AnyClass } from '@leyyo/core';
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

describe('handlers of the application', () => {
  test('[queue-t67] workers and dispatchers loaded but not in the application are never started', async () => {
    assert.ok(StrayWorker.name !== '' && StrayDispatcher.name !== '');
    await start(FirstWorker);
    testMatch.same(
      workers.list().map((p) => p.queue),
      ['scopes.run-first'],
    );
  });

  test('[queue-t68] two applications in one process do not share their workers', async () => {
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

  test('[queue-t318] a start that fails its checks never takes a job: the workers start in @OnServe', async () => {
    const queue = QueueMemory.create().configure({}).attach();
    @Injectable()
    class FailingVerification {
      @OnVerify()
      async verify(): Promise<void> {
        await queue.add('scopes.run-first', { data: {} });
        throw new Error('injected verification failure');
      }
    }
    await assert.rejects(testTool.lifecycle([QueueHost, FirstWorker, FailingVerification]).start());
    await testTool.settle(20);
    testMatch.same(workers.list(), []);
    testMatch.same(ran, []);
  });
});
