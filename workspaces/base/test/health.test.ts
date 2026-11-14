import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, connections, ServiceUnavailableError, tasks } from '@leyyo/core';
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
import type { WireJob } from '@leyyo/queue';

/** A memory queue whose open fails while `failOpen` is set. */
class FlakyQueue extends QueueMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky queue. */
  static flaky(name: string): QueueSetup<FlakyQueue, QueueMemoryOptions> {
    return new QueueSetup<FlakyQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new FlakyQueue(n, settings),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}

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
  it('[8.1.1] every connection gets a non-critical check once @leyyo/app-infra is loaded', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = QueueMemory.create('main').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    const report = await health.check();
    expect(report.components['queue-main']).toMatchObject({ status: 'UP', critical: false });
    await main.close();
    await host.close();
  });

  it('[8.1.2] a required connection that cannot open stops the start', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = FlakyQueue.flaky('main').configure({}).attach();
    main.failOpen = new QueueUnavailableError({ queue: 'main', op: 'connect' });
    await expect(new QueueHost().connect()).rejects.toBeInstanceOf(QueueUnavailableError);
  });

  // Last: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  it('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and starts its workers', async () => {
    vi.useFakeTimers();
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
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
    expect(workers.list()).toHaveLength(0);
    expect((await health.check()).components['queue-jobs']).toMatchObject({
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [ReportDispatcher.name, ReportWorker.name],
    });
    await expect(jobs.add('reports.build-report', { data: 1 })).rejects.toBeInstanceOf(
      QueueUnavailableError,
    );
    jobs.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    expect(connections.find('queue', 'jobs')?.isUp).toBe(true);
    expect(workers.list()).toHaveLength(1);
    await jobs.add('reports.build-report', { data: 2 });
    await vi.advanceTimersByTimeAsync(10);
    expect(got).toEqual([2]);
    await host.close();
  });
});

describe('[8.2] tasks of leyyo run', () => {
  // After [8.1.3]: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  it('[8.2.1] a task run opens the connection and declares the dispatchers but starts no worker', async () => {
    vi.useFakeTimers();
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const got: unknown[] = [];
    @Worker({ connection: 'jobs' })
    class MailWorker {
      @OnJob('mails.send-mail')
      send(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    expect(MailWorker.name).toBe('MailWorker');
    const jobs = QueueMemory.create('jobs').configure({}).attach();
    const declare = vi.spyOn(jobs, 'declare');
    tasks.$testRequest('queue.replay');
    try {
      const host = new QueueHost();
      await host.connect();
      expect(jobs.isConnected).toBe(true);
      expect(declare).toHaveBeenCalledWith('reports.build-report');
      expect(workers.list()).toHaveLength(0);
      await jobs.add('mails.send-mail', { data: 1 });
      await vi.advanceTimersByTimeAsync(10);
      expect(got).toEqual([]);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('[8.3] what a failed call tells of the connection', () => {
  // After [8.1.3]: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  it('[8.3.1] a refused grant or a timed-out call fails that call only; the connection stays up', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const jobs = RefusingQueue.refusing('jobs').configure({}).optional().attach();
    const host = new QueueHost();
    await host.connect();
    jobs.failAdd = Object.assign(new Error('permission denied'), { code: 'auth' });
    const denied = await jobs.add('mails.send-mail', { data: 1 }).catch((e: unknown) => e);
    expect(denied).toBeInstanceOf(QueueAuthenticationError);
    expect(denied).not.toBeInstanceOf(ServiceUnavailableError);
    jobs.failAdd = Object.assign(new Error('statement timeout'), { code: 'timeout' });
    const late = await jobs.add('mails.send-mail', { data: 1 }).catch((e: unknown) => e);
    expect(late).toBeInstanceOf(QueueTimeoutError);
    expect((late as QueueTimeoutError).params['$status']).toBe(504);
    expect(connections.find('queue', 'jobs')?.isUp).toBe(true);
    jobs.failAdd = new Error('connection reset');
    await expect(jobs.add('mails.send-mail', { data: 1 })).rejects.toBeInstanceOf(
      QueueUnavailableError,
    );
    expect(connections.find('queue', 'jobs')?.isUp).toBe(false);
    await host.close();
  });
});
