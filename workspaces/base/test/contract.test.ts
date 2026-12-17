import { connections, type ConnectionDirection, Input, Output } from '@leyyo/core';
import {
  OnJob,
  QueueHost,
  queueMetrics,
  queues,
  type QueueSettings,
  QueueSetup,
  QueueUnavailableError,
  Worker,
  workers,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';
import { dataSourceContractSuite } from '@leyyo/test/vitest';
import { FlakyQueue } from './fixtures/flaky.ts';

/** What the worker of the `listen` part got. */
const mails: number[] = [];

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
  // Both start hooks, as the lifecycle runs them: the workers mount at `@OnServe`.
  host: () => {
    const host = new QueueHost();
    return {
      connect: async () => {
        await host.connect();
        await host.serve();
      },
      close: () => host.close(),
    };
  },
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
  listen: {
    define: (name) => {
      @Worker({ connection: name })
      class MailWorker {
        @OnJob('mails.send-mail')
        @Input('number')
        @Output('undefined')
        send(data: number): Promise<void> {
          mails.push(data);
          return Promise.resolve();
        }
      }
      return MailWorker.name;
    },
    setup: (name, isListening) =>
      QueueMemory.create(name).configure({ listeners: isListening, eager: false }),
    deliver: async (connection) => {
      const queue = connection as QueueMemory;
      const before = mails.length;
      await queue.add('mails.send-mail', { data: before + 1 });
      await queue.drain();
      return mails.length > before;
    },
    start: (name) => workers.start(name),
    held: (name) => workers.held(name),
    running: () => workers.list().length,
    heldLine: 'workers held back',
    sendOnly: (name) => AddOnlyMemory.createAddOnly(name).configure({}),
    reset: async () => {
      await workers.stop();
      workers.$testReset();
    },
  },
  reset: () => {
    connections.$testReset();
    queueMetrics.$testReset(); // forgets its metrics; they are created again at their first use
  },
});
