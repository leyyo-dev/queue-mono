import { connections } from '@leyyo/core';
import { QueueHost, queueMetrics, queues, QueueUnavailableError } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyQueue } from './fixtures/flaky.ts';

/** A queue of its own for every operation, so a connection tried again processes anew. */
let operations = 0;

dataSourceContractSuite(11, {
  area: 'queue',
  tech: 'memory',
  pool: queues,
  // The contract opens every connection at bootstrap: the memory connection is eager by default;
  // `lazy` tests the open on the first use (dsr.3.8), the tests of lazy.test.ts what is the area's
  // own.
  setup: (name) => FlakyQueue.flaky(name).configure({}),
  bare: (name) => QueueMemory.create(name),
  host: () => new QueueHost(),
  // A job added and processed, so both the counters and the durations are measured.
  operate: async (connection) => {
    // Every connection of the suite comes from `setup`, so it is a FlakyQueue.
    const queue = connection as FlakyQueue;
    operations++;
    const name = `contracts.check-contract-${String(operations)}`;
    let done = (): void => undefined;
    const handled = new Promise<void>((resolve) => {
      done = resolve;
    });
    const processor = await queue.process({
      queue: name,
      handler: () => {
        done();
        return Promise.resolve();
      },
    });
    await queue.add(name, { data: operations });
    await handled;
    await processor.stop();
  },
  unavailable: QueueUnavailableError,
  failOpen: (connection, isFailing) => {
    const queue = connection as FlakyQueue;
    queue.failOpen = isFailing
      ? new QueueUnavailableError({ connection: queue.name, driver: queue.tech, op: 'connect' })
      : undefined;
  },
  drop: (connection, isDropped) => {
    (connection as FlakyQueue).isDropped = isDropped;
  },
  infra: true,
  lazy: {
    setup: (name) => FlakyQueue.flaky(name).configure({ eager: false }),
    native: (connection) => (connection as FlakyQueue).native,
    hold: (connection) => {
      let release = (): void => undefined;
      (connection as FlakyQueue).openGate = new Promise((resolve) => {
        release = resolve;
      });
      return () => {
        release();
      };
    },
  },
  reset: () => {
    connections.$testReset();
    queueMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
