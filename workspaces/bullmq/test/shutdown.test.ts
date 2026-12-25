import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { logger } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { queues, type WireReceived } from '@leyyo/queue';
import { QueueBullmq } from '@leyyo/queue-bullmq';

const gate = vi.hoisted(() => Promise.withResolvers<undefined>());
/** What a worker, or its connections at their start, fails with, when it does. */
const start = vi.hoisted((): { failure: Error | undefined; refusal: Error | undefined } => ({
  failure: undefined,
  refusal: undefined,
}));
/** The last mocked worker: the function BullMQ runs its jobs with, and its events. */
const made = vi.hoisted(
  (): {
    run?: (job: object) => Promise<unknown>;
    emit?: (event: string, ids: string[]) => void;
  } => ({}),
);

vi.mock('bullmq', async () => {
  const { EventEmitter } = await import('node:events');
  class Worker extends EventEmitter {
    readonly opts = {};
    readonly backend: { close: () => Promise<void>; disconnectBlocking: () => Promise<void> };

    constructor(
      _name: string,
      handler: (job: object) => Promise<unknown>,
      options: { connection: Redis },
    ) {
      super();
      made.run = handler;
      made.emit = (event, ids) => this.emit(event, ids);
      if (start.refusal !== undefined) {
        throw start.refusal;
      }
      const blocking = options.connection.duplicate();
      blocking.on('error', () => undefined);
      const disconnect = (): Promise<void> => {
        blocking.disconnect();
        return Promise.resolve();
      };
      this.backend = { close: disconnect, disconnectBlocking: disconnect };
      this.once('finish-test', () => {
        blocking.disconnect();
      });
      void gate.promise.then(() => {
        this.emit('finish-test');
      });
    }

    close(): Promise<void> {
      return gate.promise;
    }

    waitUntilReady(): Promise<void> {
      return start.failure === undefined ? Promise.resolve() : Promise.reject(start.failure);
    }

    isRunning(): boolean {
      return true;
    }
  }
  return { Worker };
});

/** An open queue on a connection that is only said to be open. */
async function openQueue(url: string, options: object = {}): Promise<QueueBullmq> {
  const native = new Redis(url, { retryStrategy: () => undefined });
  native.on('error', () => undefined);
  // Construct worker clients eagerly, while this test's unused root stays disconnected.
  native.disconnect();
  vi.spyOn(CacheIoredis.prototype, 'isConnected', 'get').mockReturnValue(true);
  vi.spyOn(CacheIoredis.prototype, 'connect').mockResolvedValue(undefined);
  vi.spyOn(CacheIoredis.prototype, 'native', 'get').mockReturnValue(native);
  vi.spyOn(CacheIoredis.prototype, 'close').mockResolvedValue(undefined);
  const queue = QueueBullmq.create()
    .configure({ url, callTimeoutMs: 0, ...options })
    .attach();
  await queue.connect();
  return queue;
}

afterEach(() => {
  start.failure = undefined;
  start.refusal = undefined;
  logger.$testReset();
  vi.restoreAllMocks();
  queues.$testReset();
});

test('[queue-t357] a worker whose connection fails for good at its start is down, and logged', async () => {
  start.failure = new TypeError('NOPERM info');
  const lines = logger.$testCapture();
  // Nobody listens on port 1; the mocked worker reads nothing.
  const queue = await openQueue('redis://127.0.0.1:1');
  await queue.process({ queue: 'orders.created', handler: () => Promise.resolve() });
  await testTool.settle(10);
  testMatch.like(await queue.workers(), [{ queue: 'orders.created', status: 'down' }]);
  const failed = lines.filter((l) => l.message.startsWith('a bullmq worker could not start'));
  assert.equal(failed.length, 1);
  await queue.close(50);
});

test('[queue-t380] a forced stop aborts the lease as stopped, a lock that is lost as lost', async () => {
  logger.$testCapture();
  for (const [isForced, op] of [
    [true, 'stop'],
    [false, 'lock'],
  ] as const) {
    // Nobody listens on port 1; the mocked worker reads nothing.
    const queue = await openQueue('redis://127.0.0.1:1');
    const taken: WireReceived[] = [];
    const inner = queue as unknown as {
      work(options: object): Promise<{ stop(signal?: AbortSignal): Promise<void> }>;
    };
    const processor = await inner.work({
      queue: 'orders.created',
      concurrency: 1,
      onJob: (job: WireReceived) => {
        taken.push(job);
        return new Promise(() => undefined);
      },
    });
    void made.run?.({ id: 'j1', data: { h: {}, v: '{}' }, attemptsMade: 0, opts: {} });
    if (isForced) {
      void processor.stop(AbortSignal.abort());
    } else {
      made.emit?.('lockRenewalFailed', ['j1']);
    }
    const [job] = taken;
    testMatch.like(job?.leaseLost?.reason, { params: { op } });
    assert.equal(job?.isLeaseStopped?.(), isForced);
    await queue.close(50);
    queues.$testReset();
    vi.restoreAllMocks();
  }
});

test('[queue-t368] a worker that is refused leaves no connection behind', async () => {
  const sockets = new Set<Socket>();
  let taken = 0;
  const server = createServer((socket) => {
    taken++;
    sockets.add(socket);
    socket.on('error', () => undefined);
    socket.on('close', () => {
      sockets.delete(socket);
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const url = `redis://127.0.0.1:${String(address.port)}`;
  const job = { queue: 'orders.created', handler: () => Promise.resolve() };
  try {
    // Refused before a connection is made.
    for (const options of [{ lockDurationMs: 5 }, { failedKeepCount: 0 }]) {
      const queue = await openQueue(url, options);
      const error = await testTool.rejectionOf(queue.process(job));
      testMatch.like(error, { code: 'leyyo.queue.invalid-options' });
      await testTool.settle(50);
      assert.equal(taken, 0, JSON.stringify(options));
      await queue.close(50);
      queues.$testReset();
      vi.restoreAllMocks();
    }
    // Refused by BullMQ, which was given the connection.
    start.refusal = new TypeError('Custom Id cannot contain :');
    const queue = await openQueue(url);
    await testTool.rejectionOf(queue.process(job));
    await testTool.settle(100);
    assert.equal(sockets.size, 0);
    const before = taken;
    await testTool.settle(300);
    assert.equal(taken, before);
    await queue.close(50);
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    server.close();
  }
});

test('[queue-t303] a stalled BullMQ worker close cannot retain either Redis socket', async () => {
  const sockets = new Set<Socket>();
  const accepted = Promise.withResolvers<undefined>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.resume();
    socket.on('close', () => {
      sockets.delete(socket);
    });
    if (sockets.size === 2) {
      accepted.resolve(undefined);
    }
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const url = `redis://127.0.0.1:${String(address.port)}`;
  const queue = await openQueue(url);
  try {
    await queue.process({ queue: 'orders.created', handler: () => Promise.resolve() });
    await accepted.promise;
    await queue.close(80);
    await vi.waitFor(
      () => {
        assert.equal(sockets.size, 0);
      },
      { timeout: 500 },
    );
  } finally {
    gate.resolve(undefined);
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});
