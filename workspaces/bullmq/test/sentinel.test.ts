import { describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import type { Redis } from '@leyyo/cache-ioredis/sdk';
import { QueueBullmq } from '@leyyo/queue-bullmq';
import { vitestKit } from '@leyyo/test/vitest';
import { Sentinels } from './sentinels.ts';

const set = new Sentinels();

/** How long the job of the test runs: longer than either failover. */
const JOB_MS = 7000;

// Needs CACHE_IOREDIS_SENTINEL_URL and CACHE_IOREDIS_SENTINELS (`ly-redis-sentinel` of the catalog);
// skipped otherwise. It fails the primary over, so nothing else may use the set meanwhile.
describe.skipIf(!set.isSet)('bullmq over a failover of Redis Sentinel', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis 8 with Redis Sentinel: a primary, a replica, three sentinels (redis:8)',
    kind: 'container',
  });

  test('[queue-t350] a queue with the sentinels in .native(...) follows an ordered failover and a frozen primary: the running job ends once, and the worker takes the jobs added before and after', async () => {
    for (const kind of ['order', 'freeze'] as const) {
      await set.whole();
      const before = await set.primary();
      const name = `t350-${kind}-${String(Date.now())}`;
      const queue = QueueBullmq.create(name)
        .configure({ url: set.url, keyPrefix: name, commandTimeoutMs: 500 })
        .native(set.native)
        .attach();
      onTestFinished(() => queue.close());
      await queue.connect();
      const started: string[] = [];
      const ended: string[] = [];
      await queue.process<{ name: string }>({
        queue: 'emails.send-welcome',
        concurrency: 1,
        handler: async (job) => {
          started.push(job.data.name);
          await testTool.settle(job.data.name === 'long' ? JOB_MS : 0);
          ended.push(job.data.name);
        },
      });
      const long = await queue.add('emails.send-welcome', { data: { name: 'long' } });
      await testTool.until(() => started.length === 1, { timeoutMs: 5000 });
      await queue.add('emails.send-welcome', { data: { name: 'before' } });
      await set[kind]();
      await testTool.until(
        () =>
          queue.isConnected &&
          ![undefined, before.port].includes((queue.native as Redis).stream.remotePort),
        { timeoutMs: 15_000 },
      );
      await queue.add('emails.send-welcome', { data: { name: 'after' } });
      assert.deepEqual(ended, []);
      await testTool.until(() => ended.length === 3, { timeoutMs: 20_000 });
      assert.deepEqual(started, ['long', 'before', 'after']);
      assert.equal((await queue.findJob('emails.send-welcome', long))?.state, 'completed');
      await queue.close();
    }
  }, 120_000);
});
