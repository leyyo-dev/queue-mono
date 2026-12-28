import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  DeveloperError,
  Input,
  logger,
  Output,
  ServiceUnavailableError,
  tasks,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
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
  queueMetrics,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import { FlakyQueue } from './fixtures/flaky.ts';
import type { WireJob, WireProcessOptions, WireProcessor } from '@leyyo/queue';

/**
 * A memory queue whose adds fail with `failAdd`, mapped by the codes a driver would read; its adds,
 * opens, workers and pings may wait for a gate.
 */
class RefusingQueue extends QueueMemory {
  failAdd: Error | undefined;
  /** What the library throws at the open. */
  failOpen: Error | undefined;
  /** When set, an add waits for it. */
  addGate: Promise<void> | undefined;
  /** Whether an open goes on after its abort, as a driver that cannot end one does. */
  isDeaf = false;
  /** When set, an open waits for it. */
  openGate: Promise<void> | undefined;
  /** When set, a worker starts once it settles. */
  workGate: Promise<void> | undefined;
  /** When set, a ping waits for it. */
  pingGate: Promise<void> | undefined;
  /** When set, closing the connection waits for it (the connection counts as closed meanwhile). */
  closeGate: Promise<void> | undefined;
  stopGate: Promise<void> | undefined;
  /** Workers started and not stopped. */
  running = 0;

  /** The setup of a refusing queue. */
  static refusing(name: string): QueueSetup<RefusingQueue, QueueMemoryOptions> {
    return new QueueSetup<RefusingQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new RefusingQueue(n, settings),
      undefined,
    );
  }

  protected override async enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    await this.addGate;
    if (this.failAdd !== undefined) {
      throw this.failAdd;
    }
    return super.enqueue(queue, jobs);
  }

  protected override async open(signal?: AbortSignal): Promise<void> {
    const aborted = new Promise<never>((_resolve, reject) => {
      signal?.addEventListener('abort', () => {
        reject(new QueueUnavailableError({ connection: this.name, driver: this.tech }));
      });
    });
    aborted.catch(() => undefined);
    await (this.isDeaf ? this.openGate : Promise.race([this.openGate, aborted]));
    if (this.failOpen !== undefined) {
      throw this.failOpen;
    }
    await super.open();
  }

  /** Forgets the connection at once, as a driver does, then waits for `closeGate`. */
  protected override async disconnect(): Promise<void> {
    await super.disconnect();
    await this.closeGate;
  }

  protected override async sendPing(): Promise<void> {
    await this.pingGate;
    await super.sendPing();
  }

  protected override async work(options: WireProcessOptions): Promise<WireProcessor> {
    await this.workGate;
    const processor = await super.work(options);
    this.running++;
    return {
      stop: async () => {
        this.running--;
        await this.stopGate;
        await processor.stop();
      },
    };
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

/** A memory queue whose workers cannot read the jobs waiting in their queue. */
class BlindQueue extends QueueMemory {
  /** The setup of a blind queue. */
  static blind(name: string): QueueSetup<BlindQueue, QueueMemoryOptions> {
    return new QueueSetup<BlindQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new BlindQueue(n, settings),
      undefined,
    );
  }

  protected override async work(options: WireProcessOptions): Promise<WireProcessor> {
    const processor = await super.work(options);
    return {
      ...processor,
      waiting: () =>
        Promise.reject(new QueueUnavailableError({ connection: this.name, driver: this.tech })),
    };
  }
}

afterEach(async () => {
  vi.useRealTimers();
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('health checks', () => {
  // Last: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  test('[queue-t76] an optional connection that cannot open lets the start go on, fails fast, comes back and starts its workers', async () => {
    vi.useFakeTimers();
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
    @Dispatcher({ connection: 'jobs' })
    class ReportDispatcher {
      @Enqueue('reports.build-report')
      build(data: unknown): Promise<string> {
        return enqueued(data);
      }
    }
    const jobs = FlakyQueue.flaky('jobs').configure({}).optional().attach();
    jobs.failOpen = new QueueUnavailableError({ connection: 'jobs', op: 'connect' });
    const infra = testTool.infra();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    assert.equal(workers.list().length, 0);
    const check = infra.checks.get('queue-jobs');
    assert.equal(check?.critical, false);
    assert.equal(check.connection?.isRequired, false);
    // The workers are prepared before the dispatchers are declared: they decide the opens.
    testMatch.same(check.connection.users, [ReportWorker.name, ReportDispatcher.name]);
    await assert.rejects(check.check(new AbortController().signal));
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

describe('tasks of leyyo run', () => {
  // After queue-t76: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  test('[queue-t77] a task run declares the dispatchers but starts no worker; the connection opens on its first add', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Worker({ connection: 'jobs' })
    class MailWorker {
      @OnJob('mails.send-mail')
      @Input('number')
      @Output('undefined')
      send(data: number): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(MailWorker.name, 'MailWorker');
    const jobs = QueueMemory.create('jobs').configure({ eager: false }).attach();
    const declare = vi.spyOn(jobs, 'declare');
    tasks.$testRequest('queue.replay');
    try {
      const host = new QueueHost();
      await host.connect();
      await host.serve();
      // No worker is started in a task, so nothing opens the connection at start.
      assert.equal(jobs.isConnected, false);
      testMatch.same(declare.mock.calls, testMatch.someOf([['reports.build-report']]));
      assert.equal(workers.list().length, 0);
      await jobs.add('mails.send-mail', { data: 1 });
      assert.equal(jobs.isConnected, true);
      await vi.advanceTimersByTimeAsync(10);
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('what a failed call tells of the connection', () => {
  // After queue-t76: its worker and dispatcher stay in the registry, bound to the connection `jobs`.
  test('[queue-t78] a refused grant or a timed-out call fails that call only; the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const jobs = RefusingQueue.refusing('jobs').configure({}).optional().attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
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

describe('the time limit of a call', () => {
  test('[queue-t79] an add past callTimeoutMs fails with QueueTimeoutError (504); the connection stays up', async () => {
    config.load({ sources: [testTool.source()] });
    const jobs = RefusingQueue.refusing('jobs')
      .configure({ callTimeoutMs: 20 })
      .optional()
      .attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      jobs.addGate = new Promise(() => undefined);
      const late = await jobs.add('mails.send-mail', { data: 1 }).catch((e: unknown) => e);
      assert.ok(late instanceof QueueTimeoutError);
      assert.equal(late.params['$status'], 504);
      testMatch.like(late.params, {
        connection: 'jobs',
        driver: 'memory',
        op: 'add',
        timeoutMs: 20,
      });
      assert.equal(connections.find('queue', 'jobs')?.isUp, true);
    } finally {
      jobs.addGate = undefined;
      await host.close();
    }
  });

  test('[queue-t80] a worker that starts after its call timed out is stopped at once', async () => {
    const jobs = RefusingQueue.refusing('late').configure({ callTimeoutMs: 20 }).attach();
    await jobs.connect();
    let open: () => void = () => undefined;
    jobs.workGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(
      jobs.process({ queue: 'mails.send-mail', handler: () => Promise.resolve() }),
      QueueTimeoutError,
    );
    open();
    await testTool.settle(5);
    assert.equal(jobs.running, 0);
    await jobs.close();
  });

  test('[queue-t81] a ping past callTimeoutMs fails with QueueTimeoutError; an open past it leaves the connection open once it ends', async () => {
    const jobs = RefusingQueue.refusing('slow').configure({ callTimeoutMs: 20 }).attach();
    let open: () => void = () => undefined;
    jobs.isDeaf = true;
    jobs.openGate = new Promise((resolve) => {
      open = resolve;
    });
    await assert.rejects(jobs.connect(), QueueTimeoutError);
    assert.equal(jobs.isConnected, false);
    open();
    await testTool.settle(5);
    assert.equal(jobs.isConnected, true);
    jobs.pingGate = new Promise(() => undefined);
    await assert.rejects(jobs.ping(), QueueTimeoutError);
    jobs.pingGate = undefined;
    await jobs.ping();
    await jobs.close();
  });

  test('[queue-t385] an error of the library at the open is the error of the area, with it as the cause; a developer error stays', async () => {
    const jobs = RefusingQueue.refusing('refused-open').configure({}).attach();
    const reset = new Error('connection reset');
    jobs.failOpen = reset;
    const error = await testTool.rejectionOf(jobs.connect());
    assert.ok(error instanceof QueueUnavailableError);
    assert.equal(error.$causes[0], reset);
    testMatch.like(error.params, { connection: 'refused-open', op: 'connect' });
    jobs.failOpen = Object.assign(new Error('denied'), { code: 'auth' });
    await assert.rejects(jobs.connect(), QueueAuthenticationError);
    const own = new DeveloperError('leyyo.test.setup', 'A wrong setup', { hint: 'h', fix: 'f' });
    jobs.failOpen = own;
    assert.equal(await testTool.rejectionOf(jobs.connect()), own);
    jobs.failOpen = undefined;
    await jobs.connect();
    assert.equal(jobs.isConnected, true);
    await jobs.close();
  });

  test('[queue-t366] an open that hangs is given up at callTimeoutMs, so the next call opens again', async () => {
    const jobs = RefusingQueue.refusing('hung-open').configure({ callTimeoutMs: 50 }).attach();
    jobs.openGate = new Promise(() => undefined);
    await assert.rejects(jobs.connect(), QueueTimeoutError);
    // The network is back.
    jobs.openGate = undefined;
    await jobs.connect();
    assert.equal(jobs.isConnected, true);
    await jobs.close();
  });

  test('[queue-t361] an open its caller aborts fails at once and ends the open of the driver, so the next one opens again', async () => {
    const jobs = RefusingQueue.refusing('aborted').configure({ callTimeoutMs: 5000 }).attach();
    jobs.openGate = new Promise(() => undefined);
    const controller = new AbortController();
    const connecting = testTool.rejectionOf(jobs.connect(controller.signal));
    await testTool.settle(5);
    controller.abort();
    const error = await Promise.race([connecting, testTool.settle(500)]);
    assert.ok(error instanceof QueueUnavailableError);
    // Aborted before it begins: nothing is opened.
    await assert.rejects(jobs.connect(controller.signal), QueueUnavailableError);
    jobs.openGate = undefined;
    await jobs.connect();
    assert.equal(jobs.isConnected, true);
    await jobs.close();
  });

  test('[queue-t362] the host hands the deadline of a shared open to the connection', async () => {
    config.load({ sources: [testTool.source()] });
    const jobs = RefusingQueue.refusing('shared').configure({ eager: true }).attach();
    const connect = vi.spyOn(jobs, 'connect');
    const host = new QueueHost();
    await host.connect();
    assert.ok(connect.mock.calls[0]?.[0] instanceof AbortSignal);
    await host.close();
  });

  test('[queue-t82] callTimeoutMs 0 turns the limit off; callTimeoutMs and maxQueues out of their range are refused', async () => {
    const jobs = RefusingQueue.refusing('unbounded').configure({ callTimeoutMs: 0 }).attach();
    await jobs.connect();
    let open: () => void = () => undefined;
    jobs.addGate = new Promise((resolve) => {
      open = resolve;
    });
    const adding = jobs.add('mails.send-mail', { data: 1 });
    await testTool.settle(30);
    open();
    await adding;
    await jobs.close();
    for (const options of [
      { callTimeoutMs: -1 },
      { callTimeoutMs: 3_600_001 },
      { maxQueues: 0 },
      { maxQueues: 1.5 },
    ]) {
      assert.throws(
        () => QueueMemory.create('bad-limit').configure(options).attach(),
        DeveloperError,
      );
      queues.$testReset();
    }
  });

  test('[queue-t83] maxQueues bounds the producer markers of the queues a connection adds to', async () => {
    const jobs = QueueMemory.create('few-queues').configure({ maxQueues: 2 }).attach();
    await jobs.connect();
    for (const queue of ['mails.send-a', 'mails.send-b', 'mails.send-c']) {
      await jobs.add(queue, { data: 1 });
    }
    // Read only: the markers are private state of the base.
    const writers = (jobs as unknown as { _queueWriters: { size: number } })._queueWriters;
    assert.equal(writers.size, 2);
    await jobs.close();
  });
  test('[queue-t84] a close whose connection never closes ends within callTimeoutMs and says so once', async () => {
    const lines = logger.$testCapture();
    try {
      const jobs = RefusingQueue.refusing('stuck-close').configure({ callTimeoutMs: 30 }).attach();
      await jobs.connect();
      jobs.closeGate = new Promise(() => undefined);
      const started = Date.now();
      await jobs.close();
      assert.ok(Date.now() - started < 1000);
      assert.equal(jobs.isConnected, false);
      assert.equal(
        lines.filter((l) =>
          l.message.startsWith('a queue connection did not close within callTimeoutMs'),
        ).length,
        1,
      );
    } finally {
      logger.$testReset();
    }
  });

  test('[queue-t301] host close finishes while one driver is stuck and closes the other connection', async () => {
    const stuck = RefusingQueue.refusing('host-stuck').configure({ callTimeoutMs: 0 }).attach();
    const healthy = QueueMemory.create('host-healthy').configure({}).attach();
    await Promise.all([stuck.connect(), healthy.connect()]);
    const release = Promise.withResolvers<undefined>();
    stuck.closeGate = release.promise;
    try {
      await new QueueHost().close({
        stage: 'shutdown',
        signal: new AbortController().signal,
        timeoutMs: 90,
      });
      assert.equal(stuck.isConnected, false);
      assert.equal(healthy.isConnected, false);
    } finally {
      release.resolve(undefined);
    }
  });

  test('[queue-t302] a close with a budget disconnects the queue after its wire worker stop stalls', async () => {
    const queue = RefusingQueue.refusing('stuck-wire-stop')
      .configure({ callTimeoutMs: 25 })
      .attach();
    await queue.connect();
    const processing = await queue.process({
      queue: 'mails.send-mail',
      handler: () => Promise.resolve(),
    });
    const release = Promise.withResolvers<undefined>();
    queue.stopGate = release.promise;
    try {
      // A plain close would wait for the stop; the budget of a shutdown bounds it.
      await queue.close(50);
      assert.equal(queue.running, 0);
      assert.equal(queue.isConnected, false);
    } finally {
      release.resolve(undefined);
      await processing.stop();
    }
  });
});

describe('the workers in the health check', () => {
  test('[queue-t198] the check lists the workers with the jobs waiting; one that ended makes it DOWN', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const jobs = QueueMemory.create('jobs').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const processor = await jobs.process({
        queue: 'stocks.count-stock',
        handler: () => Promise.resolve(),
      });
      await jobs.add('stocks.count-stock', { data: 1 });
      await jobs.drain();
      const check = infra.checks.get('queue-jobs');
      assert.equal(check?.critical, false);
      // The workers of the tests before run on this connection too; this one is looked at.
      const read = async (): Promise<{ status: string; mine: unknown[] }> => {
        const result = (await check.check(new AbortController().signal)) as {
          status: string;
          details: { workers: { queue: string }[] };
        };
        return {
          status: result.status,
          mine: result.details.workers.filter((w) => w.queue === 'stocks.count-stock'),
        };
      };
      testMatch.same(await read(), {
        status: 'UP',
        mine: [{ queue: 'stocks.count-stock', status: 'running', handling: 0, waiting: 0 }],
      });
      jobs.$testEnd('stocks.count-stock');
      await jobs.add('stocks.count-stock', { data: 2 });
      testMatch.same(await read(), {
        status: 'DOWN',
        mine: [{ queue: 'stocks.count-stock', status: 'down', handling: 0 }],
      });
      await processor.stop();
      testMatch.like(await read(), { mine: [] });
    } finally {
      await host.close();
    }
  });

  test('[queue-t272] a count of the jobs waiting that cannot be read is left out, never a failure', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const jobs = BlindQueue.blind('jobs').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const processor = await jobs.process({
        queue: 'stocks.audit-stock',
        handler: () => Promise.resolve(),
      });
      // The workers of the file run on this connection too; this one is looked at.
      testMatch.same(
        (await jobs.workers()).filter((w) => w.queue === 'stocks.audit-stock'),
        [{ queue: 'stocks.audit-stock', status: 'running', handling: 0 }],
      );
      const check = infra.checks.get('queue-jobs');
      assert.ok(check !== undefined);
      testMatch.like(await check.check(new AbortController().signal), { status: 'UP' });
      assert.equal(infra.metrics.get('queue_jobs_waiting')?.calls.length ?? 0, 0);
      await processor.stop();
    } finally {
      await host.close();
    }
  });

  test('[queue-t199] the jobs waiting read at a check go to queue_jobs_waiting', async () => {
    const infra = testTool.infra();
    const jobs = QueueMemory.create('waiting').configure({}).attach();
    await jobs.connect();
    let release: () => void = () => undefined;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    assert.equal((await jobs.workers()).length, 0);
    const processor = await jobs.process({ queue: 'stocks.move-stock', handler: () => held });
    try {
      for (let i = 0; i < 3; i++) {
        await jobs.add('stocks.move-stock', { data: i });
      }
      testMatch.same(await jobs.workers(), [
        { queue: 'stocks.move-stock', status: 'running', handling: 1, waiting: 2 },
      ]);
      release();
      await jobs.drain();
      testMatch.like(await jobs.workers(), [{ waiting: 0, handling: 0 }]);
      const labels = { connection: 'waiting', queue: 'stocks.move-stock' };
      testMatch.same(infra.metrics.get('queue_jobs_waiting')?.calls, [
        { op: 'inc', labels, value: 2 },
        { op: 'dec', labels, value: 2 },
      ]);
    } finally {
      release();
      await processor.stop();
      await jobs.close();
    }
  });

  test('[queue-t280] a first read of 0 writes a sample, so the series exists', () => {
    const infra = testTool.infra();
    queueMetrics.waiting('main', 'stocks.move-stock', 0);
    queueMetrics.waiting('main', 'stocks.move-stock', 0);
    testMatch.same(infra.metrics.get('queue_jobs_waiting')?.calls, [
      { op: 'inc', labels: { connection: 'main', queue: 'stocks.move-stock' }, value: 0 },
    ]);
  });
});
