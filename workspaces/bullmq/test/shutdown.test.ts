import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { queues } from '@leyyo/queue';
import { QueueBullmq } from '@leyyo/queue-bullmq';

const gate = vi.hoisted(() => Promise.withResolvers<undefined>());

vi.mock('bullmq', async () => {
  const { EventEmitter } = await import('node:events');
  class Worker extends EventEmitter {
    readonly opts = {};
    readonly backend: { close: () => Promise<void>; disconnectBlocking: () => Promise<void> };

    constructor(_name: string, _handler: unknown, options: { connection: Redis }) {
      super();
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
  }
  return { Worker };
});

afterEach(() => {
  vi.restoreAllMocks();
  queues.$testReset();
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
  const native = new Redis(url, { retryStrategy: () => undefined });
  native.on('error', () => undefined);
  // Construct worker clients eagerly, while this test's unused root stays disconnected.
  native.disconnect();
  vi.spyOn(CacheIoredis.prototype, 'isConnected', 'get').mockReturnValue(true);
  vi.spyOn(CacheIoredis.prototype, 'connect').mockResolvedValue(undefined);
  vi.spyOn(CacheIoredis.prototype, 'native', 'get').mockReturnValue(native);
  vi.spyOn(CacheIoredis.prototype, 'close').mockResolvedValue(undefined);
  const queue = QueueBullmq.create().configure({ url, callTimeoutMs: 0 }).attach();
  try {
    await queue.connect();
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
