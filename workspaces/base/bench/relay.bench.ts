import { afterAll, beforeAll, describe, test } from 'vitest';
import { isolated, type IsolatedRunOptions } from '@leyyo/core';
import { QueueHost } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import type { RelayReport } from './fixtures/relay-report.ts';

/**
 * The adds of one round, each round on a queue of its own: the memory queue finds the place of a
 * job by its priority in a scan of the waiting ones, so one long queue would measure that scan. A
 * round of the worker also starts the worker: the time of `worker start` is taken off before
 * dividing by the adds.
 */
const COUNT = 1000;
/** The queue of the next round. */
let round = 0;
const nextQueue = (): string => `rentals.send-receipt-${String(++round)}`;
/** The worker loads the TypeScript sources, as the bench process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/queue-mono', '--import', 'tsx'],
};
const report = isolated.entry<RelayReport>(
  'queue-bench.RelayReport',
  new URL('./fixtures/relay-report.ts', import.meta.url),
);
const ROUNDS = { time: 0, iterations: 15, warmupIterations: 2 } as const;

describe(`an add of an isolated worker against one on the main thread, ${String(COUNT)} a round (memory queue)`, () => {
  let main: QueueMemory;
  const host = new QueueHost();

  beforeAll(async () => {
    main = QueueMemory.create().configure({ retries: 0 }).attach();
    await main.connect();
    await host.connect();
  });

  afterAll(async () => {
    await host.close();
    await main.close();
  });

  test('add', async ({ bench }) => {
    await bench.compare(
      bench('main thread, awaited one by one', async () => {
        const queue = nextQueue();
        for (let index = 0; index < COUNT; index++) {
          await main.add(queue, { data: { index } });
        }
      }),
      bench('worker start, no add', () => report.run('idle', [], OPTIONS)),
      bench('worker, relayed, awaited one by one', () =>
        report.run('addOneByOne', [nextQueue(), COUNT], OPTIONS),
      ),
      bench('worker, relayed, many at once', () =>
        report.run('addAtOnce', [nextQueue(), COUNT], OPTIONS),
      ),
      ROUNDS,
    );
  });
});
