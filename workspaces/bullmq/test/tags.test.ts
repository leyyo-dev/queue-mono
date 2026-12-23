import { afterAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import { Redis } from '@leyyo/cache-ioredis/sdk';
import { queues } from '@leyyo/queue';
import { QueueBullmq } from '@leyyo/queue-bullmq';
import { vitestKit } from '@leyyo/test/vitest';

// Live: the single server with QUEUE_BULLMQ_URL (`redis://:password@host:6379/1`), a Redis Cluster
// with QUEUE_BULLMQ_CLUSTER_URL (`redis://127.0.0.1:47000`); each is skipped without its key.
const env = testTool.envOf('QUEUE_BULLMQ');
const single = env['url'];
const clustered = env['clusterUrl'];

afterAll(() => {
  queues.$testReset();
  cache.$testReset();
});

/** Every key of the pattern, on every primary of a cluster or on the one server. */
async function keysOf(client: CacheIoredis['native'], pattern: string): Promise<string[]> {
  const nodes = client instanceof Redis ? [client] : client.nodes('master');
  return (await Promise.all(nodes.map((n) => n.keys(pattern)))).flat();
}

/** BullMQ sees `{queue}`; everything Leyyo shows keeps the plain name. */
function tagged(n: number, url: string, isCluster: boolean): void {
  const prefix = `t${String(process.pid)}x${String(Date.now())}${String(n)}`;
  const queueName = `${prefix}.send-mail`;
  let bull: QueueBullmq;
  let root: CacheIoredis | undefined;

  afterAll(async () => {
    const client = bull.native;
    // One at a time: on a cluster the keys of different queues live in different slots.
    for (const key of await keysOf(client, `${prefix}:*`)) {
      await client.del(key);
    }
    await bull.close();
    await root?.close();
  });

  test(`[queue-t147] the keys carry the tagged name, the job the plain one`, async () => {
    if (isCluster) {
      root = CacheIoredis.create(`${prefix}-cache`).configure({ url }).cluster().attach();
    }
    bull = QueueBullmq.create(prefix).configure({ url, keyPrefix: prefix }).attach();
    await bull.connect();
    assert.equal(bull.native instanceof Redis, !isCluster);
    const got: { queue: string; id: string }[] = [];
    const processor = await bull.process<number>({
      queue: queueName,
      handler: (job) => {
        got.push({ queue: job.queue, id: job.id });
        return Promise.resolve();
      },
    });
    const id = await bull.add(queueName, { data: 1 });
    const end = Date.now() + 10_000;
    let state: string | undefined;
    while (state !== 'completed' && Date.now() < end) {
      state = (await bull.findJob(queueName, id))?.state;
      await testTool.settle(25);
    }
    testMatch.same(got, [{ queue: queueName, id }]);
    testMatch.like(await bull.findJob(queueName, id), { queue: queueName, id });
    assert.equal(processor.queue, queueName);
    await processor.stop();

    const keys = await keysOf(bull.native, `${prefix}:*`);
    assert.ok(keys.length > 0);
    for (const key of keys) {
      assert.equal(key.startsWith(`${prefix}:{${queueName}}:`), true);
    }
    // On a cluster every key of the queue is in one slot; a single server has no slots.
    const native = bull.native;
    const slots =
      native instanceof Redis
        ? new Set([0])
        : new Set(await Promise.all(keys.map((k) => native.cluster('KEYSLOT', k))));
    assert.equal(slots.size, 1);
  });
}

describe.skipIf(single === undefined)('hash tags on a single server', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  tagged(1, single ?? '', false);
});

describe.skipIf(clustered === undefined)('hash tags on a Redis Cluster', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis Cluster 7.0.10 (grokzen/redis-cluster:7.0.10)',
    kind: 'container',
  });
  tagged(2, clustered ?? '', true);
});
