import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  defineUnit,
  Fqn,
  Input,
  lazyEntry,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { OnJob, QueueHost, queues, Worker, workers, type WireReceived } from '@leyyo/queue';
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
  logger.$testReset();
  await testResets.$testRun();
});

/** What the lazy workers of this file got. */
const got: string[] = [];

/** How a lazy unit's entry behaves when it is imported. */
type Define = (fqn: string, queue: string) => void;

/** Defines the worker class of a lazy worker, as its module would when imported. */
const defineWorker: Define = (fqn, queue) => {
  @Fqn(fqn)
  @Worker()
  class ReportWorker {
    @OnJob(queue)
    @Input('string')
    @Output('undefined')
    build(data: string): Promise<void> {
      got.push(data);
      return Promise.resolve();
    }
  }
  return ReportWorker;
};

interface LazyUnit {
  readonly fqn: string;
  readonly queue: string;
  /** How many times the unit's entry was imported. */
  imports: number;
  /** Whether its module defined the class (it evaluates once, like a module). */
  isDefined: boolean;
}

let sequence = 0;

/**
 * Defines a unit whose entry defines the worker when it is imported, counting the imports. Every
 * call gives a new FQN and queue: the catalog and the registry are global.
 */
const lazyUnit = (define: Define = defineWorker): LazyUnit => {
  sequence++;
  const fqn = `test.lazy.Report${String(sequence)}Worker`;
  const queue = `reports.build-report-${String(sequence)}`;
  const unit: LazyUnit = { fqn, queue, imports: 0, isDefined: false };
  defineUnit(`test.lazy.Report${String(sequence)}Unit`, {
    entries: {
      [fqn]: async () => {
        unit.imports++;
        // A real import resolves later; the jobs that come meanwhile share it.
        await testTool.settle(5);
        // A module evaluates once: a later import() finds it, as one imported before the start.
        if (!unit.isDefined) {
          define(fqn, queue);
          unit.isDefined = true;
        }
      },
    },
  });
  return unit;
};

/** A job as a platform hands it over. */
const received = (id: string, data: unknown): WireReceived => ({
  id,
  value: JSON.stringify(data),
  headers: { 'content-type': 'application/json' },
  attempt: 1,
  retries: 3,
});

describe('a lazy worker', () => {
  test('[queue-t234] starts at start without importing its class, which loads once on its first job', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const unit = lazyUnit();
    const byEntry = lazyUnit();
    workers.lazy(unit.fqn, { queues: [unit.queue], concurrency: 3 });
    workers.lazy(lazyEntry<object>(byEntry.fqn), { queues: [byEntry.queue] });
    const main = QueueMemory.create().configure({ eager: false }).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      // An inbound user: the connection opened at start and both workers run.
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('queue', 'main')?.hasInbound, true);
      testMatch.same(
        workers
          .list()
          .map((p) => p.queue)
          .sort(),
        [unit.queue, byEntry.queue].sort(),
      );
      testMatch.same([unit.imports, byEntry.imports], [0, 0]);

      await Promise.all(['a', 'b', 'c'].map((data) => main.add(unit.queue, { data })));
      await testTool.settle(20);
      await main.drain();
      testMatch.same([...got].sort(), ['a', 'b', 'c']);
      assert.equal(unit.imports, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy worker loaded').length, 1);

      await main.add(byEntry.queue, { data: 'd' });
      await testTool.settle(20);
      await main.drain();
      assert.equal(got.at(-1), 'd');
      testMatch.same([unit.imports, byEntry.imports], [1, 1]);
    } finally {
      await host.close();
    }
  });

  test('[queue-t235] its declaration is checked where it is made; a load that fails fails the try, the job fails after its retries, and the next job loads again', async () => {
    const unit = lazyUnit();
    assert.equal(
      testTool.codeOf(() => {
        workers.lazy('not a fqn', { queues: ['reports.build-report'] });
      }),
      'leyyo.queue.invalid-worker',
    );
    assert.equal(
      testTool.codeOf(() => {
        workers.lazy(unit.fqn, { queues: [] });
      }),
      'leyyo.queue.no-queues',
    );
    assert.equal(
      testTool.codeOf(() => {
        workers.lazy(unit.fqn, { queues: [unit.queue], concurrency: 0 });
      }),
      'leyyo.queue.invalid-options',
    );
    workers.lazy(unit.fqn, { queues: [unit.queue] });
    assert.equal(
      testTool.codeOf(() => {
        workers.lazy(unit.fqn, { queues: [unit.queue] });
      }),
      'leyyo.queue.duplicate-worker',
    );
    workers.lazy('test.lazy.TypoWorker', { queues: ['reports.build-typo'] });
    config.load({ sources: [testTool.source()] });
    QueueMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.lazy-without-unit',
    );
    assert.equal(
      testTool.codeOf(() => {
        workers.lazy(lazyUnit().fqn, { queues: ['reports.build-late'] });
      }),
      'leyyo.queue.lazy-after-start',
    );
    assert.equal(unit.imports, 0);

    // A load that fails.
    await workers.stop();
    connections.$testReset();
    workers.$testReset();
    queues.$testReset();
    let isGone = true;
    const flaky = lazyUnit((fqn, queue) => {
      if (isGone) {
        throw new Error('Cannot find module ./report.worker.ts');
      }
      defineWorker(fqn, queue);
    });
    workers.lazy(flaky.fqn, { queues: [flaky.queue] });
    const main = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const lost = await main.add(flaky.queue, { data: 'lost', retries: 1, retryDelayMs: 0 });
      await testTool.settle(20);
      await main.drain();
      testMatch.like(await main.findJob(flaky.queue, lost), { state: 'failed', attempts: 2 });
      // Every try loaded again; the worker kept running.
      assert.equal(flaky.imports, 2);
      assert.ok(workers.list().some((p) => p.queue === flaky.queue));

      isGone = false;
      const kept = await main.add(flaky.queue, { data: 'kept' });
      await testTool.settle(20);
      await main.drain();
      assert.equal(got.at(-1), 'kept');
      assert.equal(flaky.imports, 3);
      testMatch.like(await main.findJob(flaky.queue, kept), { state: 'completed' });
    } finally {
      await host.close();
    }
  });

  test('[queue-t236] a pushed lazy worker loads on its first delivered job; a wrong class fails its jobs, and one imported early is not mounted eagerly', async () => {
    config.load({ sources: [testTool.source()] });
    const pushed = lazyUnit();
    const noWorker = lazyUnit((fqn) => {
      @Fqn(fqn)
      class ReportBuilder {}
      return ReportBuilder;
    });
    const otherQueue = lazyUnit((fqn) => {
      defineWorker(fqn, 'reports.build-other');
    });
    const declaring = lazyUnit((fqn, queue) => {
      @Fqn(fqn)
      @Worker()
      class DeclaringWorker {
        @OnJob(queue, { concurrency: 2 })
        @Input('string')
        @Output('undefined')
        build(): Promise<void> {
          return Promise.resolve();
        }
      }
      return DeclaringWorker;
    });
    const early = lazyUnit();
    for (const unit of [pushed, noWorker, otherQueue, declaring, early]) {
      workers.lazy(unit.fqn, { queues: [unit.queue] });
    }
    // Imported before the start by other code: the lazy declaration still holds.
    defineWorker(early.fqn, early.queue);
    early.isDefined = true;
    workers.useMode('push');
    QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      // The classes loaded by earlier tests stay in the registry and mount as decorated ones;
      // the early class is mounted once, as the lazy worker it is declared as.
      const mounted = workers.list().map((p) => p.queue);
      for (const unit of [pushed, noWorker, otherQueue, declaring, early]) {
        assert.equal(mounted.filter((q) => q === unit.queue).length, 1, unit.fqn);
      }
      assert.equal(pushed.imports, 0);
      const outcomes = await workers.deliver(pushed.queue, [
        received('a', 'pa'),
        received('b', 'pb'),
      ]);
      assert.ok(outcomes.every((o) => o.isOk));
      testMatch.same(got.slice(-2).sort(), ['pa', 'pb']);
      assert.equal(pushed.imports, 1);

      for (const unit of [noWorker, otherQueue, declaring]) {
        const [outcome] = await workers.deliver(unit.queue, [received('x', 'x')]);
        // A failed try: the platform delivers the job again.
        testMatch.like(outcome, { isOk: false, isFinal: false });
      }
      const [last] = await workers.deliver(early.queue, [received('e', 'early')]);
      assert.equal(last?.isOk, true);
      assert.equal(got.at(-1), 'early');
    } finally {
      await host.close();
    }

    // A class with options on @OnJob, imported before the start, stops it.
    await workers.stop();
    connections.$testReset();
    workers.$testReset();
    queues.$testReset();
    workers.lazy(declaring.fqn, { queues: [declaring.queue] });
    QueueMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(startHost(new QueueHost())),
      'leyyo.queue.lazy-declared-twice',
    );
  });
});
