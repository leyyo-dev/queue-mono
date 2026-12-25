import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { createServer, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import {
  QueueJobInvalidError,
  QueueTimeoutError,
  QueueUnavailableError,
  queues,
  type JobOutcome,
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

test('[queue-t358] calls given up at callTimeoutMs free their sockets; adds work again once SQS answers', async () => {
  const waiting = new Set<ServerResponse>();
  let isHung = false;
  const server = createServer((request, response) => {
    const target = String(request.headers['x-amz-target']);
    let body = '';
    request.on('data', (chunk) => {
      body += String(chunk);
    });
    request.on('end', () => {
      if (isHung) {
        waiting.add(response);
        response.on('close', () => {
          waiting.delete(response);
        });
        return;
      }
      const read = JSON.parse(body) as {
        QueueName: string;
        Entries?: readonly { readonly MessageBody: string }[];
      };
      // The SDK checks the hash of every message it sent.
      const hash = createHash('md5')
        .update(read.Entries?.[0]?.MessageBody ?? '')
        .digest('hex');
      const answer = target.endsWith('CreateQueue')
        ? {
            QueueUrl: `http://127.0.0.1/1/${read.QueueName}`,
          }
        : target.endsWith('SendMessageBatch')
          ? { Successful: [{ Id: '0', MessageId: 'm1', MD5OfMessageBody: hash }] }
          : {};
      response.setHeader('content-type', 'application/x-amz-json-1.0');
      response.end(JSON.stringify(answer));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as AddressInfo;
  const queue = QueueAws.create('half-open')
    .configure({
      endpoint: `http://127.0.0.1:${String(port)}`,
      region: 'us-east-1',
      accessKeyId: 'local',
      secretAccessKey: 'local',
      callTimeoutMs: 1000,
    })
    .attach();
  try {
    await queue.connect();
    await queue.add('emails.send-welcome', { data: 1 });
    isHung = true;
    const failed = await Promise.all(
      Array.from({ length: 50 }, () =>
        testTool.rejectionOf(queue.add('emails.send-welcome', { data: 1 })),
      ),
    );
    assert.ok(failed.every((e) => e instanceof QueueTimeoutError));
    await testTool.settle(100);
    assert.equal(waiting.size, 0);
    await assert.rejects(queue.ping(), QueueTimeoutError);
    await testTool.settle(100);
    assert.equal(waiting.size, 0);
    isHung = false;
    assert.equal(await queue.add('emails.send-welcome', { data: 1 }), 'm1');
  } finally {
    await queue.close();
    server.closeAllConnections();
    server.close();
  }
}, 15_000);

test('[queue-t359] a delete that cannot reach SQS is tried again, so the job that ran does not come back', async () => {
  let deletes = 0;
  const sent: string[] = [];
  const client = {
    send: (command: object) => {
      sent.push(command.constructor.name);
      if (command instanceof sqs.DeleteMessageCommand && ++deletes < 3) {
        return Promise.reject(Object.assign(new Error('refused'), { code: 'ECONNREFUSED' }));
      }
      return Promise.resolve({});
    },
  };
  const queue = QueueAws.create('delete').configure({ region: 'us-east-1' }).attach();
  const inner = queue as unknown as {
    _client: unknown;
    _sdk: unknown;
    _run(...args: unknown[]): Promise<void>;
  };
  inner._client = client;
  inner._sdk = sqs;
  try {
    await inner._run(
      client,
      'https://sqs/q',
      'emails_send-later',
      {
        MessageId: 'm1',
        ReceiptHandle: 'r1',
        Body: JSON.stringify({ v: '{}', h: {}, r: 3, d: 1000, b: false }),
        Attributes: { ApproximateReceiveCount: '1' },
      },
      {
        queue: 'emails.send-later',
        concurrency: 1,
        onJob: () => Promise.resolve({ isOk: true }),
      },
    );
    assert.deepEqual(sent, Array(3).fill('DeleteMessageCommand'));
  } finally {
    inner._client = undefined;
  }
});

/**
 * Runs a message whose handler ends as `end` says; its renewals are refused when `isRefused`. The
 * commands sent after the lease was lost, or all of them.
 */
async function settledAfterLoss(
  attempt: number,
  isRefused: boolean,
  end: (leaseLost: AbortSignal) => Promise<JobOutcome>,
): Promise<string[]> {
  let isDown = isRefused;
  const sent: string[] = [];
  const client = {
    send: (command: object) => {
      if (isDown) {
        return Promise.reject(new Error('refused'));
      }
      sent.push(command.constructor.name);
      return Promise.resolve({ QueueUrl: 'https://sqs/failed' });
    },
  };
  const queue = QueueAws.create(`lost-${String(attempt)}`)
    .configure({ region: 'us-east-1' })
    .attach();
  const inner = queue as unknown as {
    _client: unknown;
    _sdk: unknown;
    _run(...args: unknown[]): Promise<void>;
  };
  inner._client = client;
  inner._sdk = sqs;
  try {
    const run = inner._run(
      client,
      'https://sqs/q',
      'emails_send-later',
      {
        MessageId: 'm1',
        ReceiptHandle: 'stale',
        Body: JSON.stringify({ v: '{}', h: {}, r: 3, d: 1000, b: false }),
        Attributes: { ApproximateReceiveCount: String(attempt) },
      },
      {
        queue: 'emails.send-later',
        concurrency: 1,
        onJob: (job: { readonly leaseLost: AbortSignal }) => {
          // SQS answers again right after the lease was lost, so a settle would get through.
          job.leaseLost.addEventListener('abort', () => {
            isDown = false;
          });
          return end(job.leaseLost);
        },
      },
    );
    await vi.advanceTimersByTimeAsync(120_000);
    await run;
    return sent;
  } finally {
    inner._client = undefined;
    queues.$testReset();
  }
}

const failedTry: JobOutcome = { isOk: false, isFinal: false, error: new Error('failed') };
const untilLost = (signal: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    signal.addEventListener('abort', () => {
      resolve();
    });
  });

test('[queue-t369] a job that failed after its lease was lost is not settled: another worker may have it', async () => {
  vi.useFakeTimers();
  try {
    for (const attempt of [1, 4]) {
      const sent = await settledAfterLoss(attempt, true, async (leaseLost) => {
        await untilLost(leaseLost);
        return failedTry;
      });
      assert.deepEqual(sent, [], `attempt ${String(attempt)}`);
    }
    // Lost while a timed-out try still ran.
    const overrun = await settledAfterLoss(4, true, (leaseLost) =>
      Promise.resolve({ ...failedTry, overrun: untilLost(leaseLost) }),
    );
    assert.deepEqual(overrun, []);
    // A handler that blocked the process past the visibility: no renewal was due to be missed.
    const blocked = await settledAfterLoss(4, false, () => {
      vi.setSystemTime(Date.now() + 120_000);
      return Promise.resolve(failedTry);
    });
    assert.deepEqual(blocked, []);
    // A lease that holds settles as before.
    assert.deepEqual(await settledAfterLoss(4, false, () => Promise.resolve(failedTry)), [
      'CreateQueueCommand',
      'SendMessageCommand',
      'DeleteMessageCommand',
    ]);
  } finally {
    vi.useRealTimers();
  }
});

test('[queue-t370] a job that succeeded is deleted, also when its lease was lost', async () => {
  vi.useFakeTimers();
  try {
    const sent = await settledAfterLoss(4, true, async (leaseLost) => {
      await untilLost(leaseLost);
      return { isOk: true };
    });
    assert.deepEqual(sent, ['DeleteMessageCommand']);
  } finally {
    vi.useRealTimers();
  }
});

/** A worker of a connection of its own that gets the same message (3 retries) again and again. */
function redelivered(name: string): {
  /** The commands sent for the receive, with the reason and tries of a failed copy, and the runs. */
  receive(attempt: number, end: () => JobOutcome): Promise<{ sent: unknown[]; runs: number }>;
} {
  let sent: unknown[] = [];
  const client = {
    send: (command: { readonly input: { readonly MessageBody?: string } }) => {
      if (command instanceof sqs.SendMessageCommand) {
        const { e, a } = JSON.parse(command.input.MessageBody ?? '') as { e: string; a: number };
        sent.push([e, a]);
      } else if (!(command instanceof sqs.CreateQueueCommand)) {
        sent.push(command.constructor.name);
      }
      return Promise.resolve({ QueueUrl: 'https://sqs/failed' });
    },
  };
  const queue = QueueAws.create(name).configure({ region: 'us-east-1' }).attach();
  const inner = queue as unknown as {
    _client: unknown;
    _sdk: unknown;
    _run(...args: unknown[]): Promise<void>;
  };
  inner._sdk = sqs;
  return {
    receive: async (attempt, end) => {
      sent = [];
      let runs = 0;
      inner._client = client;
      try {
        await inner._run(
          client,
          'https://sqs/q',
          'emails_send-later',
          {
            MessageId: 'm1',
            ReceiptHandle: 'r1',
            Body: JSON.stringify({ v: '{}', h: {}, r: 3, d: 1000, b: false }),
            Attributes: { ApproximateReceiveCount: String(attempt) },
          },
          {
            queue: 'emails.send-later',
            concurrency: 1,
            onJob: () => {
              runs++;
              return Promise.resolve(end());
            },
          },
        );
      } finally {
        inner._client = undefined;
      }
      return { sent, runs };
    },
  };
}

/** The end of a handler that blocked the process past the visibility of its message. */
const blocked = (outcome: JobOutcome): JobOutcome => {
  vi.setSystemTime(Date.now() + 35_000);
  return outcome;
};

test('[queue-t371] a job whose last try blocked past its lease is moved to the failed queue when it comes again, not run', async () => {
  vi.useFakeTimers();
  try {
    const worker = redelivered('poison');
    const end = (): JobOutcome => blocked({ ...failedTry, error: new QueueTimeoutError({}) });
    // Tries are left: it runs again.
    assert.deepEqual(await worker.receive(3, end), { sent: [], runs: 1 });
    assert.deepEqual(await worker.receive(4, end), { sent: [], runs: 1 });
    assert.deepEqual(await worker.receive(5, end), {
      sent: [['leyyo.queue.QueueTimeoutError', 4], 'DeleteMessageCommand'],
      runs: 0,
    });
  } finally {
    vi.useRealTimers();
  }
});

test('[queue-t372] a final failure whose lease was lost is remembered: the job is failed when it comes again', async () => {
  vi.useFakeTimers();
  try {
    const worker = redelivered('final');
    const end = (): JobOutcome =>
      blocked({ isOk: false, isFinal: true, error: new QueueJobInvalidError({}) });
    assert.deepEqual(await worker.receive(1, end), { sent: [], runs: 1 });
    assert.deepEqual(await worker.receive(2, end), {
      sent: [['leyyo.queue.QueueJobInvalidError', 1], 'DeleteMessageCommand'],
      runs: 0,
    });
  } finally {
    vi.useRealTimers();
  }
});

test('[queue-t373] receives that ran nothing cost no try up to 3 of them; a job received more often is failed unrun', async () => {
  const worker = redelivered('received');
  for (const attempt of [5, 7]) {
    assert.deepEqual(await worker.receive(attempt, () => ({ isOk: true })), {
      sent: ['DeleteMessageCommand'],
      runs: 1,
    });
  }
  assert.deepEqual(await worker.receive(8, () => ({ isOk: true })), {
    sent: [['leyyo.queue.QueueUnavailableError', 7], 'DeleteMessageCommand'],
    runs: 0,
  });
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
