import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import { queueSuite } from '@leyyo/queue-testing';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { QueueBullmq } from '@leyyo/queue-bullmq';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a Redis Cluster when QUEUE_BULLMQ_CLUSTER_URL is set (`redis://127.0.0.1:47000`);
// skipped otherwise. The queue shares a cache connection set up with `.cluster()`; the keys of a
// run carry a prefix of their own and are removed at the end.
const url = testTool.envOf('QUEUE_BULLMQ')['clusterUrl'];

describe.skipIf(url === undefined)('bullmq on a Redis Cluster', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis Cluster 7.0.10 (grokzen/redis-cluster:7.0.10)',
    kind: 'container',
  });
  queueSuite(
    5,
    async (prefix) => {
      const root = CacheIoredis.create(`${prefix}-cache`)
        .configure({ url: url ?? '' })
        .cluster()
        .attach();
      const queue = QueueBullmq.create(prefix)
        .configure({ url: url ?? '', keyPrefix: prefix })
        .attach();
      await queue.connect();
      const native = queue.native;
      if (native instanceof Redis) {
        throw new Error('a cluster connection is expected');
      }
      return {
        queue,
        dispose: async () => {
          const keys = (
            await Promise.all(native.nodes('master').map((n) => n.keys(`${prefix}:*`)))
          ).flat();
          // One at a time: the keys of different queues live in different slots.
          for (const key of keys) {
            await native.del(key);
          }
          await root.close();
        },
      };
    },
    20_000,
  );

  test('[queue-t238] the blocking reads of a worker outlast the command timeout of the shared connection', async () => {
    const prefix = `c${String(process.pid)}x${String(Date.now())}`;
    // Shorter than the wait of the delayed job: a worker connection that kept the timeout failed
    // its blocking read and took the job only after BullMQ's wait before it runs again (15 s).
    const root = CacheIoredis.create(`${prefix}-cache`)
      .configure({ url: url ?? '', commandTimeoutMs: 500 })
      .cluster()
      .attach();
    const queue = QueueBullmq.create(prefix)
      .configure({ url: url ?? '', keyPrefix: prefix, commandTimeoutMs: 500 })
      .attach();
    await queue.connect();
    const native = queue.native;
    let ranAt = 0;
    const processor = await queue.process({
      queue: `${prefix}.remind-user`,
      handler: () => {
        ranAt = Date.now();
        return Promise.resolve();
      },
    });
    try {
      const addedAt = Date.now();
      await queue.add(`${prefix}.remind-user`, { data: {}, delayMs: 2000 });
      await testTool.until(() => ranAt > 0, { timeoutMs: 8000, intervalMs: 25 });
      assert.ok(
        ranAt - addedAt >= 1900 && ranAt - addedAt < 6000,
        `ran after ${String(ranAt - addedAt)} ms`,
      );
    } finally {
      await processor.stop();
      if (!(native instanceof Redis)) {
        const keys = (
          await Promise.all(native.nodes('master').map((n) => n.keys(`${prefix}:*`)))
        ).flat();
        for (const key of keys) {
          await native.del(key);
        }
      }
      await queue.close();
      await root.close();
    }
  }, 20_000);
});
