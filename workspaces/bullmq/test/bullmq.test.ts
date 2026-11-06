import { describe } from 'vitest';
import { IoRedisCache } from '@leyyo/cache-ioredis';
import { queueSuite } from '@leyyo/queue/testing';
import { BullMqQueue } from '@leyyo/queue-bullmq';

// Runs against a real server when QUEUE_REDIS_URL is set (`redis://:password@host:6379/0`);
// skipped otherwise. The keys of a run carry a prefix of their own and are removed at the end.
const url = process.env['QUEUE_REDIS_URL'];

describe.skipIf(url === undefined)('[2] bullmq', () => {
  queueSuite(
    2,
    async (prefix) => {
      const redis = IoRedisCache.create(`${prefix}-redis`)
        .ioredis({ url: url ?? '' })
        .attach();
      const queue = BullMqQueue.create(prefix).redis(redis).bullmq({ prefix }).attach();
      await queue.connect();
      return {
        queue,
        dispose: async () => {
          const keys = await redis.native.keys(`${prefix}:*`);
          if (keys.length > 0) {
            await redis.native.del(...keys);
          }
          await redis.close();
        },
      };
    },
    20_000,
  );
});
