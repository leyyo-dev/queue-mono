import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { queueSuite } from '@leyyo/queue/testing';
import { Redis } from '@leyyo/cache-ioredis';
import { QueueBullmq } from '@leyyo/queue-bullmq';

// Runs against a real server when QUEUE_BULLMQ_URL is set (`redis://:password@host:6379/0`);
// skipped otherwise. The keys of a run carry a prefix of their own and are removed at the end.
const url = testTool.envOf('QUEUE_BULLMQ')['url'];

describe.skipIf(url === undefined)('[2] bullmq', () => {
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
