import { once } from 'node:events';
import { createServer, type ServerResponse } from 'node:http';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import {
  QueueUnavailableError,
  queues,
  type WireProcessOptions,
  type WireProcessor,
} from '@leyyo/queue';
import { QueueAws } from '@leyyo/queue-aws';
import { sqs } from '@leyyo/queue-aws/sdk';

afterEach(() => {
  vi.restoreAllMocks();
  queues.$testReset();
});

test('[queue-t307] shutdown aborts the SQS ListQueues socket during opening', async () => {
  const request = Promise.withResolvers<ServerResponse>();
  const server = createServer((_request, response) => {
    request.resolve(response);
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const destroy = vi.spyOn(sqs.SQSClient.prototype, 'destroy');
  const queue = QueueAws.create()
    .configure({
      endpoint: `http://127.0.0.1:${String(address.port)}`,
      region: 'us-east-1',
      accessKeyId: 'local',
      secretAccessKey: 'local',
      callTimeoutMs: 0,
    })
    .attach();
  const connecting = queue.connect().catch((e: unknown) => e);
  try {
    const response = await request.promise;
    await queue.close(80);
    await vi.waitFor(
      () => {
        assert.equal(response.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof QueueUnavailableError);
    assert.equal(destroy.mock.calls.length, 1);
    assert.equal(queue.isConnected, false);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

test('[queue-t308] an SQS receive that resolves after shutdown does not admit a job', async () => {
  const entered = Promise.withResolvers<AbortSignal | undefined>();
  const gate = Promise.withResolvers<sqs.ReceiveMessageCommandOutput>();
  const sdk: {
    send(
      command: sqs.ReceiveMessageCommand,
      options?: { abortSignal?: AbortSignal },
    ): Promise<object>;
  } = sqs.SQSClient.prototype;
  vi.spyOn(sdk, 'send').mockImplementation((command, options) => {
    if (command instanceof sqs.ReceiveMessageCommand) {
      entered.resolve(options?.abortSignal);
      return gate.promise;
    }
    return Promise.resolve({ QueueUrl: 'http://127.0.0.1:1/queue' });
  });
  const queue = QueueAws.create().configure({ region: 'us-east-1', callTimeoutMs: 0 }).attach();
  const run = vi
    .spyOn(queue as unknown as { _run(): Promise<void> }, '_run')
    .mockResolvedValue(undefined);
  // The stop of the driver's worker ends once its loop returned and its runs settled.
  const workerStopped = Promise.withResolvers<undefined>();
  const driver = queue as unknown as {
    work(options: WireProcessOptions): Promise<WireProcessor>;
  };
  const work = driver.work.bind(queue);
  vi.spyOn(driver, 'work').mockImplementation(async (options) => {
    const processor = await work(options);
    return {
      ...processor,
      stop: (signal) => {
        const stopping = processor.stop(signal);
        workerStopped.resolve(stopping.then(() => undefined));
        return stopping;
      },
    };
  });
  await queue.connect();
  await queue.process({ queue: 'orders.created', handler: () => Promise.resolve() });
  try {
    const signal = await entered.promise;
    await queue.close(80);
    assert.equal(signal?.aborted, true);
    gate.resolve({ $metadata: {}, Messages: [{ MessageId: 'late', ReceiptHandle: 'late' }] });
    // Follows the worker's stop: settles once the loop returned and its runs settled.
    await workerStopped.promise;
    assert.equal(run.mock.calls.length, 0);
  } finally {
    gate.resolve({ $metadata: {} });
  }
});
