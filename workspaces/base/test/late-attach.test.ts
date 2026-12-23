import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  type BaseError,
  Config,
  ConfigLoadError,
  config,
  type ConnectionDirection,
  connections,
  type DeveloperError,
  Field,
  Injectable,
  Input,
  logger,
  OnBootstrap,
  OnReady,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  Dispatcher,
  Enqueue,
  enqueued,
  OnJob,
  QueueHost,
  type QueueOptions,
  type QueueSettings,
  QueueSetup,
  QueueUnavailableError,
  queues,
  Worker,
  workers,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import { CountingQueue, FlakyQueue } from './fixtures/flaky.ts';

afterEach(async () => {
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
  heard.length = 0;
  steps.bootstrap = () => undefined;
  steps.ready = () => undefined;
});

/** A connection left for its first use, as a driver of a real server is by default. */
const COLD = { eager: false };

/** What the workers of this file got. */
const heard: string[] = [];

/** What the application's hooks of a test do; set by the test before the start. */
const steps: { bootstrap: () => Promise<void> | void; ready: () => Promise<void> | void } = {
  bootstrap: () => undefined,
  ready: () => undefined,
};

/** An application class whose bootstrap hook runs after `QueueHost` opened the connections. */
@Injectable()
class AppSetup {
  @OnBootstrap({ after: [QueueHost] })
  async attach(): Promise<void> {
    await steps.bootstrap();
  }

  @OnReady({ after: [QueueHost] })
  async use(): Promise<void> {
    await steps.ready();
  }
}

/** An application class whose bootstrap hook says it runs before `QueueHost`. */
@Injectable()
class EarlySetup {
  @OnBootstrap({ before: [QueueHost] })
  attach(): void {
    QueueMemory.create('early').configure(COLD).attach();
  }
}

/** A worker of the connection `late`, which no test attaches before the host's bootstrap hook. */
@Worker({ connection: 'late' })
class LateWorker {
  @OnJob('lates.write-entry')
  @Input('string')
  @Output('undefined')
  write(data: string): Promise<void> {
    heard.push(data);
    return Promise.resolve();
  }
}

/** A dispatcher of the connection `late`. */
@Dispatcher({ connection: 'late' })
class LateDispatcher {
  @Enqueue('lates.write-entry')
  @Input('string')
  write(data: string): Promise<string> {
    return enqueued(data);
  }
}

@Config('queue.test.LateMemoryConfig', { prefix: 'QUEUE_LATE_MEMORY', onDemand: true })
class LateMemoryConfig implements QueueOptions {
  @Field('leyyo.core.Integer')
  retries!: number;
}

/** A memory queue that reads `QUEUE_LATE_MEMORY_*`, like a driver with a config class. */
class LateMemory extends QueueMemory {
  static createLate(name?: string): QueueSetup<LateMemory, QueueMemoryOptions> {
    return new QueueSetup<LateMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new LateMemory(n, settings),
      LateMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, QueueMemoryOptions>,
  ) {
    super(name, settings);
  }
}

/** A memory queue that only adds jobs, like a driver without a way to take them. */
class OutboundMemory extends QueueMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createOutbound(name?: string): QueueSetup<OutboundMemory, QueueMemoryOptions> {
    return new QueueSetup<OutboundMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new OutboundMemory(n, settings),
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

function load(env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source(env, 'env')] });
}

describe('connections attached inside a bootstrap hook (record-39)', () => {
  test('[queue-t334] a connection attached in a bootstrap hook after the host opens on its first add, has its health check and closes at shutdown', async () => {
    const infra = testTool.infra();
    load();
    let late: QueueMemory | undefined;
    steps.bootstrap = () => {
      late = QueueMemory.create('late').configure(COLD).attach();
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      assert.equal(connections.find('queue', 'late')?.isIdle, true);
      assert.ok(infra.checks.has('queue-late'));
      await late.add('lates.write-entry', { data: 'a' });
      assert.equal(late.isConnected, true);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[queue-t335] an eager connection attached in a bootstrap hook is open before the ready hooks use it, opened once', async () => {
    load();
    let late: CountingQueue | undefined;
    let wasOpenAtReady: boolean | undefined;
    steps.bootstrap = () => {
      late = CountingQueue.counting('late').configure({ eager: true }).attach();
    };
    steps.ready = async () => {
      wasOpenAtReady = late?.isConnected;
      await late?.add('lates.write-entry', { data: 'a' });
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.equal(wasOpenAtReady, true);
      assert.equal(late?.opensBegun, 1);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[queue-t336] an eager connection attached in a bootstrap hook that cannot open fails the start with QueueUnavailableError', async () => {
    load({ CONNECTIONS_START_TRIES: '1' });
    steps.bootstrap = () => {
      const late = FlakyQueue.flaky('late').configure({ eager: true }).attach();
      late.failOpen = new QueueUnavailableError({ connection: 'late', op: 'connect' });
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'QueueHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof QueueUnavailableError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });

  test('[queue-t337] a wrong config of a connection attached in a bootstrap hook fails the start', async () => {
    load({ QUEUE_LATE_MEMORY_RETRIES: 'many' });
    steps.bootstrap = () => {
      LateMemory.createLate('late').configure(LateMemoryConfig).attach();
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
  });

  test('[queue-t338] the workers and dispatchers of a connection attached in a bootstrap hook are prepared, declared and run jobs like those of one attached in time', async () => {
    const infra = testTool.infra();
    load();
    let late: CountingQueue | undefined;
    steps.bootstrap = () => {
      // Left for its first use: its worker opens it at start.
      late = CountingQueue.counting('late').configure(COLD).attach();
    };
    let wasOpenAtReady: boolean | undefined;
    steps.ready = () => {
      wasOpenAtReady = late?.isConnected;
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup, LateWorker, LateDispatcher]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(wasOpenAtReady, true);
      assert.equal(late.opensBegun, 1);
      const connection = infra.checks.get('queue-late')?.connection;
      // The workers first, then the dispatchers, as at bootstrap.
      testMatch.same(connection?.users, [LateWorker.name, LateDispatcher.name]);
      assert.equal(connection?.hasInbound, true);
      assert.equal(workers.list().length, 1);
      assert.equal(late.running, 1);
      await new LateDispatcher().write('a');
      await late.drain();
      testMatch.same(heard, ['a']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.running, 0);
    assert.equal(late.isConnected, false);
  });

  test('[queue-t339] a worker or a dispatcher whose connection is never attached still fails the start with leyyo.queue.not-found', async () => {
    load();
    QueueMemory.create().configure({}).attach();
    for (const cls of [LateWorker, LateDispatcher]) {
      const lifecycle = testTool.lifecycle([QueueHost, AppSetup, cls]);
      const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
      assert.equal((error as DeveloperError).code, 'leyyo.queue.not-found');
      testMatch.like(error.params, { name: 'late' });
      assert.equal(lifecycle.state, 'failed');
      assert.equal(workers.list().length, 0);
    }
  });

  test('[queue-t340] a connection attached while the application runs opens on its first add and closes at shutdown; an eager one that cannot open is logged as an error', async () => {
    const infra = testTool.infra();
    load({ CONNECTIONS_START_TRIES: '1' });
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup]);
    await lifecycle.start();
    const lines = logger.$testCapture();
    const late = QueueMemory.create('runtime').configure(COLD).attach();
    try {
      assert.equal(connections.find('queue', 'runtime')?.isIdle, true);
      assert.ok(infra.checks.has('queue-runtime'));
      await late.add('lates.write-entry', { data: 'a' });
      assert.equal(late.isConnected, true);
      const failing = FlakyQueue.flaky('failing').configure({ eager: true }).attach();
      failing.failOpen = new QueueUnavailableError({ connection: 'failing', op: 'connect' });
      await testTool.until(() =>
        lines.some((line) => line.message === 'A queue connection attached after the start failed'),
      );
      assert.ok(
        (await testTool.rejectionOf(failing.add('lates.write-entry', { data: 'a' }))) instanceof
          QueueUnavailableError,
      );
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[queue-t341] a worker of a connection attached in a bootstrap hook that only adds jobs fails the start with its own error, as at bootstrap', async () => {
    load();
    let late: OutboundMemory | undefined;
    steps.bootstrap = () => {
      late = OutboundMemory.createOutbound('late').configure(COLD).attach();
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup, LateWorker]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    // A developer error reaches the caller as it is, as the one of a connection attached in time.
    assert.equal((error as DeveloperError).code, 'leyyo.core.connections.inbound-on-outbound');
    testMatch.like(error.params, { connection: 'late' });
    assert.equal(lifecycle.state, 'failed');
    assert.equal(late?.isConnected, false);
    assert.equal(workers.list().length, 0);
  });

  test('[queue-t342] a bootstrap hook that says before: [QueueHost] attaches in time; a connection attached after the shutdown is not opened', async () => {
    load();
    const lifecycle = testTool.lifecycle([QueueHost, EarlySetup]);
    await lifecycle.start();
    try {
      assert.equal(connections.find('queue', 'early')?.isIdle, true);
      await queues.get('early').add('lates.write-entry', { data: 'a' });
    } finally {
      await lifecycle.stop();
    }
    const after = CountingQueue.counting('after').configure({ eager: true }).attach();
    await testTool.flush();
    assert.equal(after.isConnected, false);
    assert.equal(after.opensBegun, 0);
  });

  test('[queue-t343] the workers of a connection attached in a bootstrap hook with its workers off are held back, and workers.start starts them', async () => {
    const infra = testTool.infra();
    load();
    let late: QueueMemory | undefined;
    steps.bootstrap = () => {
      late = QueueMemory.create('late')
        .configure({ ...COLD, listeners: false })
        .attach();
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup, LateWorker]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      testMatch.same(workers.held('late'), [LateWorker.name]);
      testMatch.same(infra.checks.get('queue-late')?.connection?.users, [LateWorker.name]);
      assert.equal(workers.list().length, 0);
      await workers.start('late');
      assert.equal(workers.list().length, 1);
      await late.add('lates.write-entry', { data: 'b' });
      await late.drain();
      testMatch.same(heard, ['b']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[queue-t344] a setup left without attach() in a bootstrap hook, attached by the check of the named connections at verify, fails the start with its wrong config', async () => {
    load({ QUEUE_LATE_MEMORY_RETRIES: 'many' });
    steps.bootstrap = () => {
      // No `.attach()`: the host's own check at `verify` attaches it, after it waited for the others.
      LateMemory.createLate('late').configure(LateMemoryConfig);
    };
    const lifecycle = testTool.lifecycle([QueueHost, AppSetup, LateDispatcher]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'QueueHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });
});
