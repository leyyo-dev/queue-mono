import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { queueSuite } from '@leyyo/queue-testing';
import { QueueAws } from '@leyyo/queue-aws';
import { sqs } from '@leyyo/queue-aws/sdk';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against an SQS-compatible server when QUEUE_AWS_ENDPOINT is set (ElasticMQ or LocalStack,
// `ly-elasticmq`, `http://127.0.0.1:39324`); skipped otherwise. The queues of a run start with a prefix of their
// own and are deleted at the end.
const endpoint = testTool.envOf('QUEUE_AWS')['endpoint'];

describe.skipIf(endpoint === undefined)('sqs', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-aws',
    target: 'ElasticMQ (softwaremill/elasticmq-native:latest)',
    kind: 'emulator',
  });
  queueSuite(
    2,
    async (prefix) => {
      const queue = QueueAws.create(prefix)
        .configure({ region: 'us-east-1', endpoint: endpoint ?? '' })
        .native({ credentials: { accessKeyId: 'local', secretAccessKey: 'local' } })
        .attach();
      await queue.connect();
      const client = queue.native;
      return {
        queue,
        readsWaiting: true,
        dispose: async () => {
          const listed = await client.send(new sqs.ListQueuesCommand({ QueueNamePrefix: prefix }));
          for (const url of listed.QueueUrls ?? []) {
            await client.send(new sqs.DeleteQueueCommand({ QueueUrl: url }));
          }
        },
      };
    },
    20_000,
  );
});
