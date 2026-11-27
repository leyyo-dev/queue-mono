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
  Worker,
  workers,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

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
  @Field('leyyo.core.Integer') retries!: number;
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
  test('[queue-t219] a connection without workers stays closed at start, healthy, and opens on its first add, once for concurrent ones', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    QueueMemory.create('jobs').configure({}).attach();
    const lazy = GatedMemory.createGated('lazy').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    try {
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
    await assert.rejects(new QueueHost().connect(), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
  });

  test('[queue-t221] a connection with a worker opens at start, so does an eager one; QUEUE_EAGER wins; a worker on a driver that only adds jobs is a developer error', async () => {
    assert.equal(MailWorker.name, 'MailWorker');
    config.load({ sources: [testTool.source()] });
    const jobs = QueueMemory.create('jobs').configure({}).attach();
    const eager = QueueMemory.create('eager').configure({ eager: true }).attach();
    const lazy = QueueMemory.create('lazy').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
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
      await testTool.rejectionCodeOf(new QueueHost().connect()),
      'leyyo.core.connections.inbound-on-outbound',
    );
    assert.equal(addOnly.isConnected, false);
  });

  test('[queue-t222] held-back workers do not start at start, are logged once and wait in the health check until workers.start; QUEUE_LISTENERS=off wins', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const lines = logger.$testCapture();
    const jobs = QueueMemory.create('jobs').configure({ listeners: false }).attach();
    const host = new QueueHost();
    await host.connect();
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
    const listening = QueueMemory.create('jobs').configure({ listeners: true }).attach();
    const offHost = new QueueHost();
    await offHost.connect();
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
});
