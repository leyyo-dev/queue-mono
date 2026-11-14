import { connections } from '@leyyo/core';
import '@leyyo/app-infra';
import { health, metrics, MetricsService } from '@leyyo/app-infra';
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
      ? new QueueUnavailableError({ queue: queue.name, op: 'connect' })
      : undefined;
  },
  health,
  metrics: {
    service: () => new MetricsService(),
    attach: (service) => {
      queueMetrics.attach(service);
    },
    render: (service) => service.render(),
  },
  reset: () => {
    connections.$testReset();
    health.$testReset();
    queueMetrics.$testReset();
    // The host attaches the metrics to the service of the process; a new attach needs it empty.
    metrics.registry.clear();
  },
});
