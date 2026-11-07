import { describe } from 'vitest';
import { queueSuite } from '@leyyo/queue/testing';
import { AwsSqsQueue, sqs } from '@leyyo/queue-aws';

// Runs against an SQS-compatible server when QUEUE_SQS_ENDPOINT is set (ElasticMQ or LocalStack,
// `http://localhost:9324`); skipped otherwise. The queues of a run start with a prefix of their
// own and are deleted at the end.
const endpoint = process.env['QUEUE_SQS_ENDPOINT'];

describe.skipIf(endpoint === undefined)('[2] sqs', () => {
  queueSuite(
    2,
    async (prefix) => {
      const queue = AwsSqsQueue.create(prefix)
        .sqs({
          region: 'us-east-1',
          endpoint: endpoint ?? '',
          credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
        })
        .attach();
      await queue.connect();
      const client = queue.native;
      return {
        queue,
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
