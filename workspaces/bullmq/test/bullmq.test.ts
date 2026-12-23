import { describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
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
});
