import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { QueueUnavailableError } from '@leyyo/queue';
import { queueSuite } from '@leyyo/queue-testing';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { QueueBullmq } from '@leyyo/queue-bullmq';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when QUEUE_BULLMQ_URL is set (`redis://:password@host:6379/0`);
// skipped otherwise. The keys of a run carry a prefix of their own and are removed at the end.
const url = testTool.envOf('QUEUE_BULLMQ')['url'];

describe.skipIf(url === undefined)('bullmq', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  queueSuite(
    2,
    async (prefix) => {
      const queue = QueueBullmq.create(prefix)
        .configure({ url: url ?? '', keyPrefix: prefix })
        .attach();
      await queue.connect();
      // A plain URL makes a single Redis connection, not a cluster.
      const native = queue.native;
      if (!(native instanceof Redis)) {
        throw new Error('a single Redis connection is expected');
      }
      const redis = native.duplicate({ lazyConnect: false, enableOfflineQueue: true });
      return {
        queue,
        dispose: async () => {
          const keys = await redis.keys(`${prefix}:*`);
          if (keys.length > 0) {
            await redis.del(...keys);
          }
          redis.disconnect();
        },
      };
    },
    20_000,
  );
});

describe.skipIf(url === undefined)('bullmq worker', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  test('[queue-t191] a worker that waited longer than the command timeout still takes a new job', async () => {
    const prefix = `leyyo-t-wait-${String(Date.now())}`;
    // The command timeout of the queue's connection (2 s by default) never reaches the worker's
    // blocking reads: they wait as long as BullMQ asks.
    const queue = QueueBullmq.create(prefix)
      .configure({ url: url ?? '', keyPrefix: prefix, commandTimeoutMs: 1000 })
      .attach();
    await queue.connect();
    const native = queue.native;
    onTestFinished(async () => {
      await queue.close();
      if (native instanceof Redis) {
        const redis = native.duplicate({ lazyConnect: false, enableOfflineQueue: true });
        const keys = await redis.keys(`${prefix}:*`);
        if (keys.length > 0) {
          await redis.del(...keys);
        }
        redis.disconnect();
      }
    });
    const taken: unknown[] = [];
    await queue.process({
      queue: 'emails.send-welcome',
      handler: (job) => {
        taken.push(job.data);
        return Promise.resolve();
      },
    });
    await testTool.settle(3000);
    await queue.add('emails.send-welcome', { data: { to: 'ada' } });
    await testTool.until(() => taken.length === 1, { timeoutMs: 5000 });
    assert.deepEqual(taken, [{ to: 'ada' }]);
  }, 20_000);

  /**
   * A connection that reaches Redis through a proxy: while it is `cut`, the proxy ends every
   * connection, old and new, with the given answer; `silent`, it takes them and says nothing.
   */
  const throughProxy = async (): Promise<{
    queue: QueueBullmq;
    sockets: Set<Socket>;
    cut: (refusal: string) => void;
    silence: () => void;
    restore: () => void;
  }> => {
    const prefix = `leyyo-t-start-${String(Date.now())}`;
    const target = new URL(url ?? '');
    const sockets = new Set<Socket>();
    let state: { readonly refusal?: string } | undefined;
    const proxy = createServer((socket) => {
      socket.on('error', () => undefined);
      if (state?.refusal !== undefined) {
        socket.end(state.refusal);
        return;
      }
      sockets.add(socket);
      if (state !== undefined) {
        return;
      }
      const up = connect(Number(target.port), target.hostname);
      up.on('error', () => undefined);
      socket.on('close', () => {
        sockets.delete(socket);
        up.destroy();
      });
      up.on('close', () => {
        socket.destroy();
      });
      socket.pipe(up).pipe(socket);
    });
    proxy.listen(0, '127.0.0.1');
    await once(proxy, 'listening');
    const through = new URL(target);
    through.hostname = '127.0.0.1';
    through.port = String((proxy.address() as AddressInfo).port);
    const queue = QueueBullmq.create(prefix)
      .configure({ url: through.href, keyPrefix: prefix, callTimeoutMs: 5000 })
      .attach();
    onTestFinished(async () => {
      await queue.close();
      for (const socket of sockets) {
        socket.destroy();
      }
      proxy.close();
      const redis = new Redis(url ?? '');
      const keys = await redis.keys(`${prefix}:*`);
      if (keys.length > 0) {
        await redis.del(...keys);
      }
      redis.disconnect();
    });
    return {
      queue,
      sockets,
      cut: (refusal) => {
        state = { refusal };
        for (const socket of sockets) {
          socket.destroy();
        }
      },
      silence: () => {
        state = {};
      },
      restore: () => {
        state = undefined;
      },
    };
  };

  /**
   * Starts a worker while Redis ends every connection with `refusal`, then lets it be reached and
   * adds a job: what the worker took, and what is told about it.
   */
  const startDuringOutage = async (
    refusal: string,
  ): Promise<{ taken: unknown[]; workers: unknown }> => {
    const { queue, cut, restore } = await throughProxy();
    await queue.connect();
    cut(refusal);
    const taken: unknown[] = [];
    await queue.process({
      queue: 'emails.send-welcome',
      handler: (job) => {
        taken.push(job.data);
        return Promise.resolve();
      },
    });
    await testTool.settle(1500);
    restore();
    await testTool.until(() => queue.isConnected, { timeoutMs: 10_000 });
    await queue.add('emails.send-welcome', { data: { to: 'ada' } });
    await testTool.until(() => taken.length === 1, { timeoutMs: 10_000 });
    return { taken, workers: await queue.workers() };
  };

  test('[queue-t364] a queue first used while Redis is away takes jobs once it is back', async () => {
    const { queue, cut, restore } = await throughProxy();
    await queue.connect();
    cut('');
    // The driver's own calls: the base would refuse them as the connection is known to be down.
    const inner = queue as unknown as {
      enqueue(name: string, jobs: object[]): Promise<string[]>;
      enqueueFlow(jobs: object[]): Promise<Record<string, string>>;
    };
    const job = {
      value: '{}',
      headers: {},
      delayMs: 0,
      retries: 0,
      retryDelayMs: 0,
      isBackoff: false,
      priority: 0,
    };
    const flowJob = { ...job, ref: 'a', queue: 'emails.send-flow', dependsOn: [] };
    // The first commands of the queue and of the flow producer run out of time.
    await Promise.all([
      testTool.rejectionOf(inner.enqueue('emails.send-first', [job])),
      testTool.rejectionOf(inner.enqueueFlow([flowJob])),
    ]);
    restore();
    await testTool.until(() => queue.isConnected, { timeoutMs: 10_000 });
    assert.equal((await inner.enqueue('emails.send-first', [job])).length, 1);
    assert.equal(Object.keys(await inner.enqueueFlow([flowJob])).length, 1);
  }, 40_000);

  test('[queue-t365] an open its caller aborts ends while Redis does not answer, and the next one opens', async () => {
    const { queue, sockets, silence, restore } = await throughProxy();
    silence();
    const controller = new AbortController();
    const connecting = testTool.rejectionOf(queue.connect(controller.signal));
    await testTool.until(() => sockets.size > 0);
    const at = Date.now();
    controller.abort();
    assert.ok((await connecting) instanceof QueueUnavailableError);
    assert.ok(Date.now() - at < 500);
    restore();
    await queue.connect();
    assert.equal(queue.isConnected, true);
  }, 20_000);

  test('[queue-t355] a worker started while Redis drops connections takes jobs once it is back', async () => {
    const { taken, workers } = await startDuringOutage('');
    assert.deepEqual(taken, [{ to: 'ada' }]);
    testMatch.like(workers, [{ status: 'running' }]);
  }, 40_000);

  test('[queue-t356] a worker started while Redis has no room for clients takes jobs once it has', async () => {
    const { taken, workers } = await startDuringOutage('-ERR max number of clients reached\r\n');
    assert.deepEqual(taken, [{ to: 'ada' }]);
    testMatch.like(workers, [{ status: 'running' }]);
  }, 40_000);
});
