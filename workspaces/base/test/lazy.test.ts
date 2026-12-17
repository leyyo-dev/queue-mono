import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  Field,
  Input,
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

describe('queue connections opened on their first use', () => {
  test('[queue-t220] a wrong config still stops the start of a connection that would open later', async () => {
    config.load({ sources: [testTool.source({ QUEUE_LAZY_MEMORY_RETRIES: 'many' })] });
    const lazy = LazyMemory.createLazy('lazy').configure(LazyMemoryConfig).attach();
    await assert.rejects(startHost(new QueueHost()), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
  });

  test('[queue-t221] an eager connection opens at start; QUEUE_EAGER wins over the connection either way', async () => {
    config.load({ sources: [testTool.source()] });
    // The connection of the file's worker; it opens at start for it.
    QueueMemory.create('jobs').configure({}).attach();
    const eager = QueueMemory.create('eager').configure({ eager: true }).attach();
    const lazy = QueueMemory.create('lazy').configure({ eager: false }).attach();
    const host = new QueueHost();
    await startHost(host);
    testMatch.same([eager.isConnected, lazy.isConnected], [true, false]);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ QUEUE_EAGER: 'false' })] });
    QueueMemory.create('jobs').configure({}).attach();
    const forced = QueueMemory.create('eager').configure({ eager: true }).attach();
    const off = new QueueHost();
    await startHost(off);
    assert.equal(forced.isConnected, false);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ QUEUE_EAGER: 'on' })] });
    QueueMemory.create('jobs').configure({}).attach();
    const every = QueueMemory.create('lazy').configure({ eager: false }).attach();
    const on = new QueueHost();
    await startHost(on);
    assert.equal(every.isConnected, true);
    await on.close();
  });

  test('[queue-t270] a pushed worker opens nothing of its connection and is never held back', async () => {
    // The worker pushed here is the file's worker.
    assert.equal(MailWorker.name, 'MailWorker');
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

  test('[queue-t228] an optional connection whose first open fails is marked down, fails at once and is opened again in the background', async () => {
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

  test('[queue-t232] the native store of a memory connection opened on its first use is a developer error again after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = QueueMemory.create('lazy').configure({ eager: false }).attach();
    QueueMemory.create('jobs').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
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
