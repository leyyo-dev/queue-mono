import { afterAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues } from '@leyyo/queue';
import { QueueAws } from '@leyyo/queue-aws';
import { sqs } from '@leyyo/queue-aws/sdk';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against an SQS-compatible server when QUEUE_AWS_ENDPOINT is set; skipped otherwise.
const endpoint = testTool.envOf('QUEUE_AWS')['endpoint'];
const prefix = `f${String(process.pid)}x${String(Date.now())}`;

describe.skipIf(endpoint === undefined)('failed jobs', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-aws',
    target: 'ElasticMQ (softwaremill/elasticmq-native:latest)',
    kind: 'emulator',
  });
  const queue = QueueAws.create(prefix)
    .configure({ region: 'us-east-1', endpoint: endpoint ?? 'http://localhost' })
    .native({ credentials: { accessKeyId: 'local', secretAccessKey: 'local' } })
    .attach();

  afterAll(async () => {
    if (!queue.isConnected) {
      return;
    }
    const client = queue.native;
    const listed = await client.send(new sqs.ListQueuesCommand({ QueueNamePrefix: prefix }));
    await queue.close();
    for (const url of listed.QueueUrls ?? []) {
      await client.send(new sqs.DeleteQueueCommand({ QueueUrl: url }));
    }
    queues.$testReset();
  });

  test('[queue-t28] a job that fails for good is moved to <name>--failed with its error and tries', async () => {
    await queue.connect();
    let runs = 0;
    const processor = await queue.process({
      queue: `${prefix}.sync-crm`,
      handler: () => {
        runs++;
        return Promise.reject(new TypeError('broken'));
      },
    });
    await queue.add(`${prefix}.sync-crm`, { data: { id: 7 }, retries: 0 });
    const client = queue.native;
    const { QueueUrl } = await client.send(
      new sqs.GetQueueUrlCommand({ QueueName: `${prefix}_sync-crm--failed` }),
    );
    let body: string | undefined;
    const end = Date.now() + 10_000;
    while (body === undefined && Date.now() < end) {
      const got = await client.send(
        new sqs.ReceiveMessageCommand({ QueueUrl, WaitTimeSeconds: 1 }),
      );
      body = got.Messages?.[0]?.Body;
    }
    await processor.stop();
    assert.equal(runs, 1);
    testMatch.like(JSON.parse(body ?? '{}'), { v: '{"id":7}', e: 'TypeError', a: 1 });
  });
});
