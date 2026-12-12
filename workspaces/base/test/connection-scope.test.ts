import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { Config, config, connections, Field, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  QueueConnectionScopeItems,
  QueueHost,
  QueueSetup,
  Worker,
  queues,
  OnJob,
  workers,
  type QueueConnectionScope,
  type QueueSettings,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: QueueHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(async () => {
  await reset();
});

/** Back to a process without queues, connections, workers or config. */
async function reset(): Promise<void> {
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

@Config('queue.test.ScopedMemoryConfig', { prefix: 'QUEUE_SCOPED_MEMORY', onDemand: true })
class ScopedMemoryConfig implements QueueMemoryOptions {
  @Field('boolean')
  eager!: boolean;
}

/**
 * A memory queue with a config whose options ask for a client per request, as a driver that turns
 * its config's values (`toOptions`) might.
 */
class ScopedMemory extends QueueMemory {
  static scoped(name?: string): QueueSetup<ScopedMemory, QueueMemoryOptions, ScopedMemoryConfig> {
    return new QueueSetup<ScopedMemory, QueueMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n) => new ScopedMemory(n, settings),
      ScopedMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, ScopedMemoryConfig>,
  ) {
    super(name, settings);
  }

  protected override toOptions(values: ScopedMemoryConfig): QueueMemoryOptions {
    return { eager: values.eager, connectionScope: 'request' };
  }
}

/** A memory queue with a config whose driver runs per request, as an edge driver would. */
class ScopedEdgeMemory extends ScopedMemory {
  static scopedEdge(
    name?: string,
  ): QueueSetup<ScopedEdgeMemory, QueueMemoryOptions, ScopedMemoryConfig> {
    return new QueueSetup<ScopedEdgeMemory, QueueMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n) => new ScopedEdgeMemory(n, settings),
      ScopedMemoryConfig,
    );
  }

  protected override get connectionScopes(): readonly QueueConnectionScope[] {
    return ['process', 'request'];
  }
}

/** A memory queue that opens a client per request, as an edge driver would. */
class EdgeMemory extends QueueMemory {
  static edge(name?: string): QueueSetup<EdgeMemory, QueueMemoryOptions> {
    return new QueueSetup<EdgeMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new EdgeMemory(n, settings),
      undefined,
    );
  }

  protected override get connectionScopes(): readonly QueueConnectionScope[] {
    return ['process', 'request'];
  }
}

describe('connection scope', () => {
  test('[queue-t247] a connection runs for the process; a driver without request refuses it at attach, or at start from a config; the lazy open stays', async () => {
    config.load({ sources: [testTool.source()] });
    const main = QueueMemory.create('main').configure({}).attach();
    const given = QueueMemory.create('given')
      .configure({ connectionScope: 'process', eager: false })
      .attach();
    assert.equal(main.connectionScope, 'process');
    assert.equal(given.connectionScope, 'process');
    // The scope does not change when a connection opens (dsr.3.8): read at start, opened on use.
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    assert.equal(main.isConnected, true);
    assert.equal(given.isConnected, false);
    await given.add('mails.send-mail', { data: 1 });
    assert.equal(given.isConnected, true);
    await host.close();
    assert.equal(
      testTool.codeOf(() =>
        QueueMemory.create('edge').configure({ connectionScope: 'request' }).attach(),
      ),
      'leyyo.queue.unsupported-scope',
    );

    await reset();
    ScopedMemory.scoped().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ QUEUE_SCOPED_MEMORY_EAGER: 'false' })] });
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.unsupported-scope',
    );
  });

  test('[queue-t248] a driver that runs per request takes the request scope, never eager (not even by default) nor under a worker or a pulling process; every scope has a text', async () => {
    config.load({ sources: [testTool.source()] });
    const edge = EdgeMemory.edge('edge')
      .configure({ connectionScope: 'request', eager: false })
      .attach();
    assert.equal(edge.connectionScope, 'request');
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    assert.equal(edge.isConnected, false);
    await edge.add('mails.send-mail', { data: 1 });
    assert.equal(edge.isConnected, true);
    await host.close();

    const texts = (en as Record<string, Record<string, string> | undefined>)[
      'leyyo.queue.QueueConnectionScope'
    ];
    testMatch.same(Object.keys(texts ?? {}).sort(), [...QueueConnectionScopeItems].sort());

    // Eager with request: refused at attach, and at start from the driver's key or QUEUE_EAGER.
    await reset();
    assert.equal(
      testTool.codeOf(() =>
        EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: true }).attach(),
      ),
      'leyyo.queue.eager-request',
    );
    await reset();
    ScopedEdgeMemory.scopedEdge().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ QUEUE_SCOPED_MEMORY_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.eager-request',
    );
    await reset();
    EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    config.load({ sources: [testTool.source({ QUEUE_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.eager-request',
    );

    // The driver's default eagerness (on for the memory driver) is ignored under request: the
    // connection never opens at start.
    await reset();
    config.load({ sources: [testTool.source()] });
    const lazy = EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    const lazyHost = new QueueHost();
    await lazyHost.connect();
    await lazyHost.serve();
    assert.equal(lazy.isConnected, false);
    // Processing on it directly in pull mode is refused like the worker pool; push mode never
    // pulls, so it stays.
    const handler = (): Promise<void> => Promise.resolve();
    assert.equal(
      await testTool.rejectionCodeOf(lazy.process({ queue: 'mails.send-mail', handler })),
      'leyyo.queue.request-inbound',
    );
    const pushed = await lazy.process({ queue: 'mails.send-mail', mode: 'push', handler });
    await pushed.stop();
    await lazyHost.close();

    // A worker on a connection of the request scope: refused at start. Last: the class
    // stays registered.
    await reset();
    config.load({ sources: [testTool.source()] });
    EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: false }).attach();
    @Worker({ connection: 'edge' })
    class EdgeWorker {
      @OnJob('mails.send-mail')
      run(): Promise<void> {
        return Promise.resolve();
      }
    }
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.request-inbound',
    );
    assert.equal(EdgeWorker.name, 'EdgeWorker');
  });
});
