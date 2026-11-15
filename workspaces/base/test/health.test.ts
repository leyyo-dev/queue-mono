import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, ServiceUnavailableError, tasks } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  Dispatcher,
  Enqueue,
  enqueued,
  OnJob,
  QueueAuthenticationError,
  type QueueErrorClass,
  QueueHost,
  queues,
  QueueSetup,
  QueueTimeoutError,
  QueueUnavailableError,
  Worker,
  workers,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import { FlakyQueue } from './fixtures/flaky.ts';
import type { WireJob } from '@leyyo/queue';

/** A memory queue whose adds fail with `failAdd`, mapped by the codes a driver would read. */
class RefusingQueue extends QueueMemory {
  failAdd: Error | undefined;

  /** The setup of a refusing queue. */
  static refusing(name: string): QueueSetup<RefusingQueue, QueueMemoryOptions> {
    return new QueueSetup<RefusingQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new RefusingQueue(n, settings),
      undefined,
    );
  }

  protected override enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    return this.failAdd === undefined ? super.enqueue(queue, jobs) : Promise.reject(this.failAdd);
  }

  protected override errorClassOf(e: unknown): QueueErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'auth'
      ? QueueAuthenticationError
      : code === 'timeout'
        ? QueueTimeoutError
        : undefined;
  }
}

afterEach(async () => {
  vi.useRealTimers();
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[8.1] health checks', () => {
  // Last: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  test('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and starts its workers', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Worker({ connection: 'jobs' })
    class ReportWorker {
      @OnJob('reports.build-report')
      build(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @Dispatcher({ connection: 'jobs' })
    class ReportDispatcher {
      @Enqueue('reports.build-report')
      build(data: unknown): Promise<string> {
        return enqueued(data);
      }
    }
    const jobs = FlakyQueue.flaky('jobs').configure({}).optional().attach();
    jobs.failOpen = new QueueUnavailableError({ queue: 'jobs', op: 'connect' });
    const host = new QueueHost();
    await host.connect();
    assert.equal(workers.list().length, 0);
    testMatch.like((await health.check()).components['queue-jobs'], {
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [ReportDispatcher.name, ReportWorker.name],
    });
    await assert.rejects(jobs.add('reports.build-report', { data: 1 }), QueueUnavailableError);
    jobs.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('queue', 'jobs')?.isUp, true);
    assert.equal(workers.list().length, 1);
    await jobs.add('reports.build-report', { data: 2 });
    await vi.advanceTimersByTimeAsync(10);
    testMatch.same(got, [2]);
    await host.close();
  });
});

describe('[8.2] tasks of leyyo run', () => {
  // After [8.1.3]: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  test('[8.2.1] a task run opens the connection and declares the dispatchers but starts no worker', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Worker({ connection: 'jobs' })
    class MailWorker {
      @OnJob('mails.send-mail')
      send(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(MailWorker.name, 'MailWorker');
    const jobs = QueueMemory.create('jobs').configure({}).attach();
    const declare = vi.spyOn(jobs, 'declare');
    tasks.$testRequest('queue.replay');
    try {
      const host = new QueueHost();
      await host.connect();
      assert.equal(jobs.isConnected, true);
      testMatch.same(declare.mock.calls, testMatch.someOf([['reports.build-report']]));
      assert.equal(workers.list().length, 0);
      await jobs.add('mails.send-mail', { data: 1 });
      await vi.advanceTimersByTimeAsync(10);
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('[8.3] what a failed call tells of the connection', () => {
  // After [8.1.3]: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  test('[8.3.1] a refused grant or a timed-out call fails that call only; the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const jobs = RefusingQueue.refusing('jobs').configure({}).optional().attach();
    const host = new QueueHost();
    await host.connect();
    jobs.failAdd = Object.assign(new Error('permission denied'), { code: 'auth' });
    const denied = await jobs.add('mails.send-mail', { data: 1 }).catch((e: unknown) => e);
    assert.ok(denied instanceof QueueAuthenticationError);
    assert.ok(!(denied instanceof ServiceUnavailableError));
    jobs.failAdd = Object.assign(new Error('statement timeout'), { code: 'timeout' });
    const late = await jobs.add('mails.send-mail', { data: 1 }).catch((e: unknown) => e);
    assert.ok(late instanceof QueueTimeoutError);
    assert.equal(late.params['$status'], 504);
    assert.equal(connections.find('queue', 'jobs')?.isUp, true);
    jobs.failAdd = new Error('connection reset');
    await assert.rejects(jobs.add('mails.send-mail', { data: 1 }), QueueUnavailableError);
    assert.equal(connections.find('queue', 'jobs')?.isUp, false);
    await host.close();
  });
});
