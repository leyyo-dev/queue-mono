import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  type ConnectionDirection,
  Field,
  Input,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnJob,
  type QueueOptions,
  QueueHost,
  queues,
  type QueueSettings,
  QueueSetup,
  QueueUnavailableError,
  Worker,
  workers,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import { FlakyQueue } from './fixtures/flaky.ts';

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: QueueHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(async () => {
  await reset();
});

/** Back to a process without connections, workers or config. */
async function reset(): Promise<void> {
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

/** What the worker of this file got. */
const got: number[] = [];

/** The worker of this file, on the connection `jobs`; every start of the file attaches it. */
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

@Config('queue.test.LazyMemoryConfig', { prefix: 'QUEUE_LAZY_MEMORY', onDemand: true })
class LazyMemoryConfig implements QueueOptions {
  @Field('leyyo.core.Integer')
  retries!: number;
}

/** A memory queue that reads `QUEUE_LAZY_MEMORY_*`, like a driver with a config class. */
class LazyMemory extends QueueMemory {
  static createLazy(name?: string): QueueSetup<LazyMemory, QueueMemoryOptions> {
    return new QueueSetup<LazyMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new LazyMemory(n, settings),
      LazyMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, QueueMemoryOptions>,
  ) {
    super(name, settings);
  }
}

/** A memory queue whose open waits for `openGate`. */
class GatedMemory extends QueueMemory {
  /** When set, an open waits for it. */
  openGate: Promise<void> | undefined;

  static createGated(name?: string): QueueSetup<GatedMemory, QueueMemoryOptions> {
    return new QueueSetup<GatedMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new GatedMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, QueueMemoryOptions>,
  ) {
    super(name, settings);
  }

  protected override async open(): Promise<void> {
    await this.openGate;
    await super.open();
  }
}

/** A memory queue of a driver that only adds jobs. */
class AddOnlyMemory extends QueueMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createAddOnly(name?: string): QueueSetup<AddOnlyMemory, QueueMemoryOptions> {
    return new QueueSetup<AddOnlyMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new AddOnlyMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, QueueMemoryOptions>,
  ) {
    super(name, settings);
  }
}

describe('queue connections opened on their first use', () => {
  test('[queue-t219] a connection without workers stays closed at start, healthy while optional (a required one is opened by its check), and opens on its first add, once for concurrent ones', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    QueueMemory.create('jobs').configure({}).attach();
    const lazy = GatedMemory.createGated('lazy').configure({ eager: false }).optional().attach();
    const needed = GatedMemory.createGated('needed').configure({ eager: false }).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      // A required idle connection is opened by its health check (the leyyo rule dsr.3.8).
      assert.equal(needed.isConnected, false);
      const neededCheck = infra.checks.get('queue-needed');
      assert.ok(neededCheck !== undefined);
      // A ping resolves with nothing: the check holds.
      assert.equal(await neededCheck.check(new AbortController().signal), undefined);
      assert.equal(needed.isConnected, true);
      assert.equal(lazy.isConnected, false);
      assert.equal(connections.find('queue', 'lazy')?.isIdle, true);
      const check = infra.checks.get('queue-lazy');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle' },
      });
      let release = (): void => undefined;
      lazy.openGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const open = vi.spyOn(lazy, 'connect');
      const adds = [1, 2, 3].map((i) => lazy.add('mails.send-mail', { data: i }));
      release();
      await Promise.all(adds);
      assert.equal(lazy.isConnected, true);
      // One open of the connection: `connect` is called by its first use only.
      assert.equal(open.mock.calls.length, 1);
      assert.equal(lazy.native.size, 3);
      assert.equal(connections.find('queue', 'lazy')?.isIdle, false);
      await check.check(new AbortController().signal);
    } finally {
      await host.close();
    }
  });

  test('[queue-t220] a wrong config still stops the start of a connection that would open later', async () => {
    config.load({ sources: [testTool.source({ QUEUE_LAZY_MEMORY_RETRIES: 'many' })] });
    const lazy = LazyMemory.createLazy('lazy').configure(LazyMemoryConfig).attach();
    await assert.rejects(startHost(new QueueHost()), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
  });

  test('[queue-t221] a connection with a worker opens at start, so does an eager one; QUEUE_EAGER wins; a worker on a driver that only adds jobs is a developer error', async () => {
    assert.equal(MailWorker.name, 'MailWorker');
    config.load({ sources: [testTool.source()] });
    const jobs = QueueMemory.create('jobs').configure({}).attach();
    const eager = QueueMemory.create('eager').configure({ eager: true }).attach();
    const lazy = QueueMemory.create('lazy').configure({ eager: false }).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    testMatch.same([jobs.isConnected, eager.isConnected, lazy.isConnected], [true, true, false]);
    assert.equal(workers.list().length, 1);
    await jobs.add('mails.send-mail', { data: 1 });
    await jobs.drain();
    testMatch.same(got, [1]);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ QUEUE_EAGER: 'false' })] });
    const forced = QueueMemory.create('eager').configure({ eager: true }).attach();
    const area = QueueMemory.create('jobs').configure({}).attach();
    const off = new QueueHost();
    await off.connect();
    // `jobs` has a worker, so it opens; `eager` gave way to QUEUE_EAGER=false.
    testMatch.same([area.isConnected, forced.isConnected], [true, false]);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ QUEUE_EAGER: 'on' })] });
    QueueMemory.create('jobs').configure({}).attach();
    const every = QueueMemory.create('lazy').configure({ eager: false }).attach();
    const on = new QueueHost();
    await on.connect();
    assert.equal(every.isConnected, true);
    await on.close();
    await reset();
    config.load({ sources: [testTool.source()] });
    const addOnly = AddOnlyMemory.createAddOnly('jobs').configure({}).attach();
    assert.equal(addOnly.direction, 'outbound');
    assert.equal(QueueMemory.create('other').configure({}).attach().direction, 'mixed');
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.core.connections.inbound-on-outbound',
    );
    assert.equal(addOnly.isConnected, false);
  });

  test('[queue-t222] held-back workers do not start at start, are logged once and wait in the health check until workers.start; QUEUE_LISTENERS=off wins', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const lines = logger.$testCapture();
    const jobs = QueueMemory.create('jobs')
      .configure({ listeners: false, eager: false })
      .optional()
      .attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(jobs.isConnected, false);
      assert.equal(workers.list().length, 0);
      testMatch.same(workers.held(), ['MailWorker']);
      testMatch.same(workers.held('other'), []);
      const held = lines.filter((l) => l.message.startsWith('workers held back'));
      assert.equal(held.length, 1);
      const [line] = held;
      assert.ok(line !== undefined);
      assert.equal(line.level, 'info');
      testMatch.like(line.fields, { connection: 'jobs', workers: ['MailWorker'] });
      const check = infra.checks.get('queue-jobs');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle', held: ['MailWorker'] },
      });
      await workers.start('jobs');
      assert.equal(jobs.isConnected, true);
      assert.equal(workers.list().length, 1);
      testMatch.same(workers.held(), []);
      assert.equal(connections.find('queue', 'jobs')?.hasInbound, true);
      await jobs.add('mails.send-mail', { data: 2 });
      await jobs.drain();
      testMatch.same(got.at(-1), 2);
    } finally {
      await host.close();
    }
    await reset();
    // QUEUE_LISTENERS=off holds the workers of every connection back, over the connection setting.
    config.load({ sources: [testTool.source({ QUEUE_LISTENERS: 'off' })] });
    const area = testTool.infra();
    const listening = QueueMemory.create('jobs')
      .configure({ listeners: true, eager: false })
      .attach();
    const offHost = new QueueHost();
    await offHost.connect();
    await offHost.serve();
    try {
      assert.equal(listening.isConnected, false);
      testMatch.same(workers.held('jobs'), ['MailWorker']);
      // Opened by an add, the connection is checked as usual; the held worker is in the details.
      await listening.add('mails.send-mail', { data: 3 });
      const check = area.checks.get('queue-jobs');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { held: ['MailWorker'] },
      });
      await workers.start();
      assert.equal(workers.list().length, 1);
      await listening.drain();
      testMatch.same(got.at(-1), 3);
    } finally {
      await offHost.close();
    }
  });

  test('[queue-t270] a pushed worker opens nothing of its connection and is never held back', async () => {
    config.load({ sources: [testTool.source({ QUEUE_LISTENERS: 'off' })] });
    const jobs = QueueMemory.create('jobs').configure({ listeners: false, eager: false }).attach();
    workers.useMode('push');
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      // Listeners off on the connection and in the process: a pulled worker would be held back.
      testMatch.same(workers.held(), []);
      assert.equal(jobs.isConnected, false);
      assert.equal(connections.find('queue', 'jobs')?.hasInbound ?? false, false);
      const outcomes = await workers.deliver(
        'mails.send-mail',
        [
          {
            id: 'a',
            value: '7',
            headers: { 'content-type': 'application/json' },
            attempt: 1,
            retries: 0,
          },
        ],
        { connection: 'jobs' },
      );
      testMatch.same(
        outcomes.map((o) => o.isOk),
        [true],
      );
      testMatch.same(got.at(-1), 7);
      assert.equal(jobs.isConnected, false);
    } finally {
      await host.close();
    }
  });

  test('[queue-t228] a first open that fails: a required connection fails the call as unavailable and opens again on its next use; an optional one is marked down, fails at once and is opened again in the background', async () => {
    config.load({ sources: [testTool.source()] });
    QueueMemory.create('jobs').configure({}).attach();
    const main = FlakyQueue.flaky('main').configure({ eager: false }).attach();
    const open = vi.spyOn(main, 'connect');
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(main.isConnected, false);
      main.failOpen = new Error('connection refused');
      await assert.rejects(main.add('mails.send-mail', { data: 1 }), QueueUnavailableError);
      assert.equal(main.isConnected, false);
      // A required connection is not failed at once: its next use reaches the server again.
      await assert.rejects(main.add('mails.send-mail', { data: 2 }), QueueUnavailableError);
      assert.equal(open.mock.calls.length, 2);
      main.failOpen = undefined;
      await main.add('mails.send-mail', { data: 3 });
      assert.equal(main.isConnected, true);
      assert.equal(open.mock.calls.length, 3);
      assert.equal(connections.find('queue', 'main')?.isUp, true);
      // Only the last add reached the server.
      assert.equal(main.native.size, 1);
    } finally {
      await host.close();
    }
    await reset();
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    try {
      QueueMemory.create('jobs').configure({}).attach();
      const audit = FlakyQueue.flaky('audit').configure({ eager: false }).optional().attach();
      const opens = vi.spyOn(audit, 'connect');
      const optionalHost = new QueueHost();
      await optionalHost.connect();
      await optionalHost.serve();
      try {
        assert.equal(audit.isConnected, false);
        assert.equal(connections.find('queue', 'audit')?.isIdle, true);
        audit.failOpen = new Error('connection refused');
        await assert.rejects(audit.add('mails.send-mail', { data: 1 }), QueueUnavailableError);
        const connection = connections.find('queue', 'audit');
        assert.equal(connection?.isUp, false);
        // Known to be down: the next use fails at once, without an open.
        await assert.rejects(audit.add('mails.send-mail', { data: 2 }), QueueUnavailableError);
        assert.equal(opens.mock.calls.length, 1);
        audit.failOpen = undefined;
        await vi.advanceTimersByTimeAsync(1000);
        assert.equal(connection.isUp, true);
        assert.equal(audit.isConnected, true);
        await audit.add('mails.send-mail', { data: 3 });
        assert.equal(audit.native.size, 1);
      } finally {
        await optionalHost.close();
      }
    } finally {
      vi.useRealTimers();
    }
  });

  test('[queue-t231] a memory connection opens at start, so its native reads at once; eager: false or QUEUE_EAGER=false leave it for its first use', async () => {
    config.load({ sources: [testTool.source()] });
    const memory = QueueMemory.create('memory').configure({}).attach();
    const lazy = QueueMemory.create('lazy').configure({ eager: false }).attach();
    // The worker of this file is bound to the connection `jobs`.
    QueueMemory.create('jobs').configure({}).attach();
    assert.equal(memory.$leyyo.isEager(), true);
    assert.equal(lazy.$leyyo.isEager(), false);
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(memory.isConnected, true);
      assert.equal(connections.find('queue', 'memory')?.isIdle, false);
      assert.equal(memory.native.size, 0);
      assert.equal(lazy.isConnected, false);
    } finally {
      await host.close();
    }
    await reset();

    // The area's key still wins over the default of the memory driver.
    config.load({ sources: [testTool.source({ QUEUE_EAGER: 'false' })] });
    const held = QueueMemory.create('held').configure({}).attach();
    assert.equal(held.$leyyo.isEager(), false);
  });

  test('[queue-t232] the native store of a memory connection is a developer error while it is not open, before the first open and after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = QueueMemory.create('lazy').configure({ eager: false }).attach();
    QueueMemory.create('jobs').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(lazy.isConnected, false);
      assert.equal(
        testTool.codeOf(() => lazy.native),
        'leyyo.queue.not-open',
      );
      await lazy.add('mails.send-mail', { data: 1 });
      assert.equal(lazy.native.size, 1);
    } finally {
      await host.close();
    }
    assert.equal(
      testTool.codeOf(() => lazy.native),
      'leyyo.queue.not-open',
    );
  });
});
