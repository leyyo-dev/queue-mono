import { afterAll, describe, expect, it } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheIoredis, Redis } from '@leyyo/cache-ioredis';
import { queues } from '@leyyo/queue';
import { QueueBullmq } from '@leyyo/queue-bullmq';

// Live: the single server with QUEUE_BULLMQ_URL (`redis://:password@host:6379/1`), a Redis Cluster
// with QUEUE_BULLMQ_CLUSTER_URL (`redis://127.0.0.1:17000`); each is skipped without its key.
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

  it(`[4.${String(n)}.1] the keys carry the tagged name, the job the plain one`, async () => {
    if (isCluster) {
      root = CacheIoredis.create(`${prefix}-cache`).configure({ url }).cluster().attach();
    }
    bull = QueueBullmq.create(prefix).configure({ url, keyPrefix: prefix }).attach();
    await bull.connect();
    expect(bull.native instanceof Redis).toBe(!isCluster);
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
      state = (await bull.getJob(queueName, id))?.state;
      await testTool.settle(25);
    }
    expect(got).toEqual([{ queue: queueName, id }]);
    expect(await bull.getJob(queueName, id)).toMatchObject({ queue: queueName, id });
    expect(processor.queue).toBe(queueName);
    await processor.stop();

    const keys = await keysOf(bull.native, `${prefix}:*`);
    expect(keys.length).toBeGreaterThan(0);
    for (const key of keys) {
      expect(key.startsWith(`${prefix}:{${queueName}}:`)).toBe(true);
    }
    // On a cluster every key of the queue is in one slot; a single server has no slots.
    const native = bull.native;
    const slots =
      native instanceof Redis
        ? new Set([0])
        : new Set(await Promise.all(keys.map((k) => native.cluster('KEYSLOT', k))));
    expect(slots.size).toBe(1);
  });
}

describe.skipIf(single === undefined)('[4.1] hash tags on a single server', () => {
  tagged(1, single ?? '', false);
});

describe.skipIf(clustered === undefined)('[4.2] hash tags on a Redis Cluster', () => {
  tagged(2, clustered ?? '', true);
});
