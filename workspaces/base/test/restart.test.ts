import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, type HookCall, Input, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { OnJob, QueueHost, queues, Worker, workers } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(async () => {
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('a host started again', () => {
  test('[queue-t324] starts its workers again after a shutdown whose stop timed out (queue-295)', async () => {
    config.load({ sources: [testTool.source()] });
    const stuck = Promise.withResolvers<undefined>();
    const got: number[] = [];
    @Worker()
    class StuckWorker {
      @OnJob('reports.build-report')
      @Input('number')
      @Output('undefined')
      async build(data: number): Promise<void> {
        got.push(data);
        if (data === 1) {
          // Ignores its signal: the stop of the shutdown gives up on it.
          await stuck.promise;
        }
      }
    }
    assert.ok(StuckWorker.name);
    const queue = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    try {
      await host.connect();
      await host.serve();
      await queue.add('reports.build-report', { data: 1 });
      await testTool.until(() => got.length === 1);
      await host.close({ timeoutMs: 60 } as HookCall);
      assert.equal(workers.list().length, 0);
      await host.connect();
      await host.serve();
      assert.equal(workers.list().length, 1);
      await queue.add('reports.build-report', { data: 2 });
      await testTool.until(() => got.length === 2);
      testMatch.same(got, [1, 2]);
    } finally {
      stuck.resolve(undefined);
      await host.close();
    }
  });
});
