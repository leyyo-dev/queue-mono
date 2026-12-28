import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  config,
  connections,
  developerWarnings,
  Fqn,
  Input,
  Lazy,
  lazyRecords,
  logger,
  Output,
  testResets,
  type AnyClass,
  type LazyRecord,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { OnJob, QueueHost, queues, Worker, workers } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

/** Runs both start hooks of the host, as the lifecycle does (`@OnBootstrap`, then `@OnServe`). */
async function startHost(host: QueueHost): Promise<void> {
  await host.connect();
  await host.serve();
}

afterEach(async () => {
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the recorded workers of this file got. */
const got: string[] = [];

/** The declaration of a worker class: its one queue and the concurrency of `@OnJob`. */
interface Declaration {
  readonly queue: string;
  readonly concurrency?: number;
}

/** How many jobs ran at once, at most, since the last reset. */
const running = { now: 0, most: 0 };

/** Defines the class of a `@Lazy()` worker under an FQN, as its module would when imported. */
const defineWorker = (fqn: string, { queue, concurrency }: Declaration): AnyClass => {
  @Fqn(fqn)
  @Lazy()
  @Worker()
  class ReportWorker {
    @OnJob(queue, concurrency === undefined ? undefined : { concurrency })
    @Input('string')
    @Output('undefined')
    async build(data: string): Promise<void> {
      running.now++;
      running.most = Math.max(running.most, running.now);
      await testTool.settle(10);
      running.now--;
      got.push(data);
    }
  }
  return ReportWorker;
};

/** The `data` of a worker's record, as `leyyo extract` writes it: `@OnJob`'s arguments as written. */
const dataOf = ({ queue, concurrency }: Declaration): LazyRecord['data'] => ({
  options: {},
  methods: [
    { member: 'build', args: concurrency === undefined ? [queue] : [queue, { concurrency }] },
  ],
});

interface RecordedWorker {
  readonly fqn: string;
  readonly queue: string;
  /** How many times its file was imported. */
  loads: number;
}

let sequence = 0;

/**
 * Registers the record of a `@Lazy()` worker, as `src/leyyo/gen/lazy.ts` does: `recorded` is what
 * `leyyo extract` read from the class, `declared` what the class declares when it is imported (they
 * differ for a stale record). Every call gives a new FQN and queue: the catalog and the registry
 * are global.
 */
const recordedWorker = (
  recorded: (queue: string) => Declaration,
  declared: (queue: string) => Declaration = recorded,
): RecordedWorker => {
  sequence++;
  const fqn = `test.lazy-record.Report${String(sequence)}Worker`;
  const queue = `reports.build-report-${String(sequence)}`;
  const worker: RecordedWorker = { fqn, queue, loads: 0 };
  let isDefined = false;
  const data = dataOf(recorded(queue));
  lazyRecords.register({
    fqn,
    kind: 'worker',
    file: `src/report-${String(sequence)}.worker.ts`,
    data,
    hash: lazyRecords.hashOf('worker', data),
    load: async () => {
      worker.loads++;
      await testTool.settle(5);
      // A module evaluates once.
      if (!isDefined) {
        defineWorker(fqn, declared(queue));
        isDefined = true;
      }
    },
  });
  return worker;
};

/** The stale-record warnings about the FQN among the captured lines. */
const staleOf = (lines: ReturnType<typeof logger.$testCapture>, fqn: string): number =>
  lines.filter(
    (l) => l.error?.code === 'leyyo.core.lazy.stale.record' && l.error.params?.['fqn'] === fqn,
  ).length;

describe('a worker of @Lazy()', () => {
  test('[queue-t240] starts from its record at start with the concurrency of its @OnJob, and its file loads once on its first job', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const worker = recordedWorker((queue) => ({ queue, concurrency: 2 }));
    const main = QueueMemory.create().configure({ eager: false }).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('queue', 'main')?.hasInbound, true);
      assert.equal(workers.list().filter((p) => p.queue === worker.queue).length, 1);
      assert.equal(worker.loads, 0);

      running.most = 0;
      await Promise.all(['a', 'b', 'c', 'd'].map((data) => main.add(worker.queue, { data })));
      await testTool.settle(30);
      await main.drain();
      testMatch.same(got.slice(-4).sort(), ['a', 'b', 'c', 'd']);
      assert.equal(worker.loads, 1);
      // The concurrency of the record, not the default of 1.
      assert.equal(running.most, 2);
      assert.equal(lines.filter((l) => l.message === 'lazy worker loaded').length, 1);
      // The class declares what its record holds (the arguments of @OnJob as written).
      assert.equal(staleOf(lines, worker.fqn), 0);
    } finally {
      await host.close();
    }
  });

  test('[queue-t241] a stale record warns and fails the jobs of a queue its class no longer runs; a class loaded at start is mounted eagerly; a second declaration or a record without a queue stops the start', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    // `leyyo extract` was not run after the queue of the class changed.
    const stale = recordedWorker(
      (queue) => ({ queue }),
      () => ({ queue: 'reports.build-other' }),
    );
    const main = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const id = await main.add(stale.queue, { data: 'x', retries: 0 });
      await testTool.settle(20);
      await main.drain();
      assert.equal(stale.loads, 1);
      assert.equal(staleOf(lines, stale.fqn), 1);
      // Not done unrun: failed, to be retried after leyyo extract.
      testMatch.like(await main.findJob(stale.queue, id), { state: 'failed' });
    } finally {
      await host.close();
    }

    // Loaded at start (`LEYYO_LAZY=off`, or imported by other code): mounted from its class, with
    // the queue of the class, and its record compared with it there.
    await workers.stop();
    connections.$testReset();
    workers.$testReset();
    queues.$testReset();
    const loaded = recordedWorker(
      (queue) => ({ queue }),
      (queue) => ({ queue: `${queue}-declared` }),
    );
    await catalog.resolve(loaded.fqn);
    const second = QueueMemory.create().configure({}).attach();
    const again = new QueueHost();
    await again.connect();
    await again.serve();
    try {
      const mounted = workers.list().map((p) => p.queue);
      assert.equal(mounted.includes(`${loaded.queue}-declared`), true, mounted.join());
      assert.equal(mounted.includes(loaded.queue), false, mounted.join());
      assert.equal(staleOf(lines, loaded.fqn), 1);
      await second.add(`${loaded.queue}-declared`, { data: 'eager' });
      await testTool.settle(20);
      await second.drain();
      assert.equal(got.at(-1), 'eager');
      assert.equal(loaded.loads, 1);
    } finally {
      await again.close();
    }

    await workers.stop();
    connections.$testReset();
    workers.$testReset();
    queues.$testReset();
    const twice = recordedWorker((queue) => ({ queue }));
    workers.lazy(twice.fqn, { queues: [twice.queue] });
    QueueMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.duplicate-worker',
    );
    assert.equal(twice.loads, 0);

    await workers.stop();
    connections.$testReset();
    workers.$testReset();
    queues.$testReset();
    catalog.$testReset();
    const data = { options: {}, methods: [] };
    lazyRecords.register({
      fqn: 'test.lazy-record.EmptyWorker',
      kind: 'worker',
      file: 'src/empty.worker.ts',
      data,
      hash: lazyRecords.hashOf('worker', data),
      load: () => Promise.resolve(),
    });
    QueueMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.no-queues',
    );
  });
});
