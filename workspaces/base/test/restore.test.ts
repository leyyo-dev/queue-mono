import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, Input, logger, Output, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnJob,
  QueueAuthenticationError,
  QueueHost,
  QueueUnavailableError,
  queues,
  Worker,
  workers,
} from '@leyyo/queue';
import { FlakyQueue } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('workers of an optional connection that comes back', () => {
  test('[queue-t256] a worker that fails to start with another error than 503 keeps waiting, is tried again with backoff and then runs a job; the check is DOWN meanwhile', async () => {
    vi.useFakeTimers();
    logger.$testCapture();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Worker({ connection: 'jobs' })
    class ReportWorker {
      @OnJob('reports.build-report')
      @Input('number')
      @Output('undefined')
      build(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    const infra = testTool.infra();
    const jobs = FlakyQueue.flaky('jobs').configure({}).optional().attach();
    jobs.failOpen = new QueueUnavailableError({ connection: 'jobs', op: 'connect' });
    const host = new QueueHost();
    try {
      await host.connect();
      await host.serve();
      testMatch.same(workers.waiting('jobs'), [ReportWorker.name]);
      const check = infra.checks.get('queue-jobs');
      assert.ok(check !== undefined);
      // Back, but the first start is refused with an error that is not a 503.
      jobs.failOpen = undefined;
      jobs.failWork = new QueueAuthenticationError({ connection: 'jobs', op: 'process' });
      await vi.advanceTimersByTimeAsync(1000);
      const connection = connections.find('queue', 'jobs');
      assert.equal(connection?.isUp, true);
      assert.equal(connection.isRestoring, true);
      assert.equal(workers.list().length, 0);
      testMatch.like(await check.check(new AbortController().signal), {
        status: 'DOWN',
        details: { waiting: [ReportWorker.name], connection: 'restoring' },
      });
      // Still refused at the next run: kept, never dropped.
      await vi.advanceTimersByTimeAsync(1000);
      testMatch.same(workers.waiting('jobs'), [ReportWorker.name]);
      jobs.failWork = undefined;
      await vi.advanceTimersByTimeAsync(4000);
      assert.equal(connection.isRestoring, false);
      testMatch.same(workers.waiting('jobs'), []);
      assert.equal(workers.list().length, 1);
      await jobs.add('reports.build-report', { data: 7 });
      await vi.advanceTimersByTimeAsync(10);
      testMatch.same(got, [7]);
      testMatch.like(await check.check(new AbortController().signal), { status: 'UP' });
    } finally {
      await host.close();
    }
  });
});
