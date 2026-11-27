import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { queueSuite } from '@leyyo/queue/testing/suite';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { QueueBullmq } from '@leyyo/queue-bullmq';

// Runs against a Redis Cluster when QUEUE_BULLMQ_CLUSTER_URL is set (`redis://127.0.0.1:17000`);
// skipped otherwise. The queue shares a cache connection set up with `.cluster()`; the keys of a
// run carry a prefix of their own and are removed at the end.
const url = testTool.envOf('QUEUE_BULLMQ')['clusterUrl'];

describe.skipIf(url === undefined)('bullmq on a Redis Cluster', () => {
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
});
