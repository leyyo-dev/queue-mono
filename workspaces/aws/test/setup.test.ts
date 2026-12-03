import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  BadRequestError,
  config,
  DeveloperError,
  envSource,
  logger,
  registry,
  Sealed,
  ServiceUnavailableError,
  stereotypes,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  QueueAuthenticationError,
  QueueBatchError,
  QueueJobRejectedError,
  QueueQuotaError,
  queues,
  QueueTimeoutError,
  QueueUnavailableError,
} from '@leyyo/queue';
import { QUEUE_AWS_CONFIG, QueueAws, QueueAwsConfig } from '@leyyo/queue-aws';
import { sqs } from '@leyyo/queue-aws/sdk';

afterEach(() => {
  config.$testReset();
  vi.unstubAllEnvs();
  queues.$testReset();
});

describe('setup without a server', () => {
  test('[queue-t29] nothing works before connecting, and SQS says what it lacks', () => {
    const queue = QueueAws.create('early').configure({ region: 'us-east-1' }).attach();
    assert.equal(queue.isConnected, false);
    testMatch.same(
      [queue.hasProgress, queue.hasPriority, queue.hasJobState, queue.hasUniqueKey],
      [false, false, false, false],
    );
    assert.throws(() => queue.native, DeveloperError);
    assert.equal(stereotypes.of(queue)?.sub, 'sqs');
  });

  test('[queue-t211] a delay above 15 minutes is refused before SQS is asked, and no job is cancelled', async () => {
    const queue = QueueAws.create('late').configure({ region: 'us-east-1' }).attach();
    assert.equal(queue.maxDelayMs, 900_000);
    assert.equal(queue.hasCancel, false);
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        queue.add('reminders.send-later', { data: {}, delayMs: 900_001 }),
      ),
      'leyyo.queue.delay-too-long',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => queue.cancel('reminders.send-later', '1')),
      'leyyo.queue.no-cancel',
    );
  });
});

describe('config', () => {
  test('[queue-t30] QUEUE_AWS_* wins over the SDK variables, which are aliases', () => {
    // The keys themselves would win over their aliases.
    vi.stubEnv('QUEUE_AWS_REGION', undefined);
    vi.stubEnv('QUEUE_AWS_ENDPOINT', undefined);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    vi.stubEnv('AWS_ENDPOINT_URL_SQS', 'http://sqs:9324');
    vi.stubEnv('QUEUE_AWS_JOBS_REGION', 'eu-central-1');
    vi.stubEnv('QUEUE_AWS_RETRIES', '5');
    const main = QueueAws.create().configure(QUEUE_AWS_CONFIG).attach();
    const jobs = QueueAws.create('jobs').configure(QUEUE_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      region: 'eu-west-1',
      endpoint: 'http://sqs:9324',
      retries: 5,
    });
    testMatch.like(jobs.$leyyo.options(), { region: 'eu-central-1' });
  });

  test('[queue-t31] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
    const sealed = registry.get(Sealed);
    const fields: (keyof QueueAwsConfig)[] = [
      'region',
      'endpoint',
      'isBaggageTrusted',
      'retries',
      'retryDelayMs',
      'isBackoff',
    ];
    testMatch.same(
      fields.filter((f) => registry.has(QueueAwsConfig, sealed, f)),
      ['region', 'endpoint', 'isBaggageTrusted'],
    );
  });

  test('[queue-t32] the credential fields of @leyyo/cloud-aws are read under QUEUE_AWS_*, sealed', () => {
    vi.stubEnv('QUEUE_AWS_PROFILE', 'dev');
    vi.stubEnv('QUEUE_AWS_ROLE_ARN', 'arn:aws:iam::1:role/jobs');
    vi.stubEnv('QUEUE_AWS_EXTERNAL_ID', 'ext');
    const queue = QueueAws.create().configure(QUEUE_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(queue.$leyyo.options(), {
      profile: 'dev',
      roleArn: 'arn:aws:iam::1:role/jobs',
      externalId: 'ext',
    });
    const sealed = registry.get(Sealed);
    assert.equal(registry.has(QueueAwsConfig, sealed, 'profile'), true);
  });

  test('[queue-t33] credential options that do not fit together fail at connect, before SQS', async () => {
    const queue = QueueAws.create('partial')
      .configure({ region: 'eu-west-1', accessKeyId: 'AKIDTEST' })
      .attach();
    const error = await testTool.rejectionOf(queue.connect());
    assert.equal((error as DeveloperError).code, 'leyyo.cloud.aws.partial-credentials');
  });
});

/** A fake SQS client: answers by the name of the command, counting the calls. */
function fakeSqs(answer: (name: string, input: Record<string, unknown>) => unknown): {
  readonly calls: string[];
  send: (command: { constructor: { name: string }; input: Record<string, unknown> }) => unknown;
} {
  const calls: string[] = [];
  return {
    calls,
    send: (command) => {
      calls.push(command.constructor.name);
      try {
        return Promise.resolve(answer(command.constructor.name, command.input));
      } catch (e) {
        return Promise.reject(e instanceof Error ? e : new Error(String(e)));
      }
    },
  };
}

describe('failures of SQS', () => {
  test('[queue-t34] a batch that fails after others were sent says which jobs are in the queue', async () => {
    const queue = QueueAws.create('batches').configure({ region: 'us-east-1' }).attach();
    let batch = 0;
    const fake = fakeSqs((name, input) => {
      if (name === 'CreateQueueCommand') {
        return { QueueUrl: 'https://sqs/q' };
      }
      batch++;
      if (batch === 2) {
        throw new Error('throttled');
      }
      const entries = input['Entries'] as { Id: string }[];
      return { Successful: entries.map((e) => ({ Id: e.Id, MessageId: `m${e.Id}` })) };
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    const jobs = Array.from({ length: 12 }, () => ({
      value: '{}',
      headers: {},
      delayMs: 0,
      priority: 0,
      retries: 0,
      retryDelayMs: 0,
      isBackoff: false,
    }));
    const error = await inner.enqueue('emails.send-many', jobs).catch((e: unknown) => e);
    inner._client = undefined;
    const ids = (error as { params: { ids: string[] } }).params.ids;
    testMatch.same(
      ids.slice(0, 10),
      Array.from({ length: 10 }, (_, i) => `m${String(i)}`),
    );
    testMatch.same(ids.slice(10), ['', '']);
  });

  test('[queue-t35] a receive that fails waits longer each time, and a missing queue is looked up again', async () => {
    const queue = QueueAws.create('receiving').configure({ region: 'us-east-1' }).attach();
    let receives = 0;
    const fake = fakeSqs((name) => {
      if (name === 'CreateQueueCommand') {
        return { QueueUrl: 'https://sqs/q' };
      }
      receives++;
      if (receives <= 2) {
        throw Object.assign(new Error('gone'), { name: 'QueueDoesNotExist' });
      }
      return { Messages: [] };
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      work: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    const processor = await inner.work({
      queue: 'emails.send-later',
      concurrency: 1,
      onJob: () => Promise.resolve({ isOk: true }),
    });
    const created = fake.calls.filter((c) => c === 'CreateQueueCommand').length;
    // 1 s after the first failure, 2 s after the second: two receives in 1.5 s.
    await testTool.settle(1500);
    assert.equal(receives, 2);
    assert.ok(fake.calls.filter((c) => c === 'CreateQueueCommand').length > created);
    await processor.stop();
    inner._client = undefined;
  });

  test('[queue-t36] refused credentials and throttled calls fail the call only, not the connection', async () => {
    const queue = QueueAws.create('refusing').configure({ region: 'us-east-1' }).attach();
    let failure: Error = new Error('nothing');
    const fake = fakeSqs((name) => {
      if (name === 'CreateQueueCommand') {
        return { QueueUrl: 'https://sqs/q' };
      }
      throw failure;
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    const job = {
      value: '{}',
      headers: {},
      delayMs: 0,
      priority: 0,
      retries: 0,
      retryDelayMs: 0,
      isBackoff: false,
    };
    const add = (name: string): Promise<unknown> => {
      failure = Object.assign(new Error(name), { name });
      return inner.enqueue('emails.send-one', [job]).catch((e: unknown) => e);
    };
    assert.ok((await add('AccessDeniedException')) instanceof QueueAuthenticationError);
    assert.ok((await add('InvalidClientTokenId')) instanceof QueueAuthenticationError);
    assert.ok((await add('ThrottlingException')) instanceof QueueQuotaError);
    assert.ok((await add('RequestTimeout')) instanceof QueueTimeoutError);
    assert.ok((await add('InternalError')) instanceof QueueUnavailableError);
    inner._client = undefined;
  });

  test('[queue-t37] entries SQS refused as sent are QueueJobRejectedError (400), entries it failed on its side QueueBatchError; neither marks the connection down', async () => {
    const queue = QueueAws.create('partial').configure({ region: 'us-east-1' }).attach();
    let failure: { Id: string; Code: string; SenderFault: boolean } = {
      Id: '1',
      Code: 'x',
      SenderFault: false,
    };
    const fake = fakeSqs((name) => {
      if (name === 'CreateQueueCommand') {
        return { QueueUrl: 'https://sqs/q' };
      }
      return { Successful: [{ Id: '0', MessageId: 'm0' }], Failed: [failure] };
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    const job = {
      value: '{}',
      headers: {},
      delayMs: 0,
      priority: 0,
      retries: 0,
      retryDelayMs: 0,
      isBackoff: false,
    };
    const add = (code: string, isSender: boolean): Promise<unknown> => {
      failure = { Id: '1', Code: code, SenderFault: isSender };
      return inner.enqueue('emails.send-two', [job, job]).catch((e: unknown) => e);
    };
    const rejected = await add('InvalidParameterValue', true);
    assert.ok(rejected instanceof QueueJobRejectedError);
    assert.ok(rejected instanceof BadRequestError);
    testMatch.like(rejected.params, {
      reasons: ['InvalidParameterValue'],
      ids: ['m0', ''],
    });
    const failed = await add('InternalError', false);
    assert.ok(failed instanceof QueueBatchError);
    assert.ok(!(failed instanceof ServiceUnavailableError));
    testMatch.like(failed.params, { ids: ['m0', ''] });
    inner._client = undefined;
  });
});

describe('queues and timed-out jobs', () => {
  test('[queue-t38] the failed queue keeps its jobs 14 days, the SQS maximum', async () => {
    const queue = QueueAws.create('retention').configure({ region: 'us-east-1' }).attach();
    const created: Record<string, unknown>[] = [];
    const fake = fakeSqs((name, input) => {
      if (name === 'CreateQueueCommand') {
        created.push(input);
      }
      return { QueueUrl: 'https://sqs/q' };
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      _url(name: string): Promise<string>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    await inner._url('emails_send-welcome--failed');
    await inner._url('emails_send-welcome');
    inner._client = undefined;
    testMatch.same(created[0], {
      QueueName: 'emails_send-welcome--failed',
      Attributes: { MessageRetentionPeriod: '1209600' },
    });
    testMatch.same(created[1], { QueueName: 'emails_send-welcome' });
  });

  test('[queue-t39] a timed-out job that still runs stays hidden with its slot, and is settled only when it ended', async () => {
    vi.useFakeTimers();
    const queue = QueueAws.create('overrun').configure({ region: 'us-east-1' }).attach();
    const hidden: unknown[] = [];
    const fake = fakeSqs((name, input) => {
      if (name === 'ChangeMessageVisibilityCommand') {
        hidden.push(input['VisibilityTimeout']);
      }
      return {};
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      _run(
        client: unknown,
        url: string,
        wireName: string,
        message: object,
        options: object,
      ): Promise<void>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    let end: () => void = () => undefined;
    const overrun = new Promise<void>((resolve) => {
      end = resolve;
    });
    let isDone = false;
    try {
      const run = inner
        ._run(
          fake,
          'https://sqs/q',
          'emails_send-slow',
          {
            MessageId: 'm1',
            ReceiptHandle: 'r1',
            Body: JSON.stringify({ v: '{}', h: {}, r: 3, d: 1000, b: false }),
            Attributes: { ApproximateReceiveCount: '1' },
          },
          {
            queue: 'emails.send-slow',
            concurrency: 1,
            onJob: () =>
              Promise.resolve({
                isOk: false,
                error: new Error('timeout'),
                isFinal: false,
                overrun,
              }),
          },
        )
        .then(() => {
          isDone = true;
        });
      // While the handler still runs, the message is only kept hidden (30 s every 10 s), never
      // given back for its next try, and the slot stays taken.
      await vi.advanceTimersByTimeAsync(25_000);
      testMatch.same(hidden, [30, 30]);
      assert.equal(isDone, false);
      end();
      await run;
      // Then it is hidden for its next try (the retry delay, 1 s), and the slot is free.
      testMatch.same(hidden, [30, 30, 1]);
      await vi.advanceTimersByTimeAsync(25_000);
      testMatch.same(hidden, [30, 30, 1]);
      assert.equal(isDone, true);
    } finally {
      inner._client = undefined;
      vi.useRealTimers();
    }
  });

  test('[queue-t40] a failed queue made before with another retention is given the 14 days', async () => {
    const queue = QueueAws.create('older').configure({ region: 'us-east-1' }).attach();
    const sent: [string, Record<string, unknown>][] = [];
    const fake = fakeSqs((name, input) => {
      sent.push([name, input]);
      if (name === 'CreateQueueCommand') {
        throw Object.assign(new Error('exists with other attributes'), { name: 'QueueNameExists' });
      }
      return { QueueUrl: 'https://sqs/failed' };
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      _url(name: string): Promise<string>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    assert.equal(await inner._url('emails_send-welcome--failed'), 'https://sqs/failed');
    inner._client = undefined;
    testMatch.same(sent.slice(1), [
      ['GetQueueUrlCommand', { QueueName: 'emails_send-welcome--failed' }],
      [
        'SetQueueAttributesCommand',
        { QueueUrl: 'https://sqs/failed', Attributes: { MessageRetentionPeriod: '1209600' } },
      ],
    ]);
  });
});

describe('limits of the connection', () => {
  test('[queue-t41] QUEUE_AWS_JOB_TIMEOUT_MS, _JOB_GRACE_MS, _CALL_TIMEOUT_MS and _MAX_QUEUES are read like on the other drivers', () => {
    vi.stubEnv('QUEUE_AWS_JOB_TIMEOUT_MS', '600000');
    vi.stubEnv('QUEUE_AWS_JOB_GRACE_MS', '20000');
    vi.stubEnv('QUEUE_AWS_CALL_TIMEOUT_MS', '30000');
    vi.stubEnv('QUEUE_AWS_MAX_QUEUES', '50');
    const main = QueueAws.create().configure(QUEUE_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      jobTimeoutMs: 600_000,
      jobGraceMs: 20_000,
      callTimeoutMs: 30_000,
      maxQueues: 50,
    });
  });
});

describe('calls of a worker outside the base', () => {
  test('[queue-t42] a run whose handler rejects is logged, never an unhandled rejection; the loop goes on and the stop ends', async () => {
    const queue = QueueAws.create('rejecting').configure({ region: 'us-east-1' }).attach();
    let receives = 0;
    const fake = {
      send: (command: { constructor: { name: string } }) => {
        const name = command.constructor.name;
        if (name === 'CreateQueueCommand') {
          return Promise.resolve({ QueueUrl: 'https://sqs/q' });
        }
        if (name === 'ReceiveMessageCommand') {
          receives++;
          // A long poll that finds nothing after a while.
          return receives === 1
            ? Promise.resolve({ Messages: [{ MessageId: 'm1', ReceiptHandle: 'r1', Body: '{}' }] })
            : testTool.settle(5).then(() => ({ Messages: [] }));
        }
        return Promise.resolve({});
      },
    };
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      work: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = fake;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    const lines = logger.$testCapture();
    try {
      const processor = await inner.work({
        queue: 'emails.send-later',
        concurrency: 1,
        onJob: () => Promise.reject(new Error('the base failed')),
      });
      await testTool.settle(30);
      await processor.stop();
      testMatch.same(unhandled, []);
      assert.ok(receives > 1);
      assert.equal(
        lines.some((l) => l.message === 'an sqs job could not be run'),
        true,
      );
    } finally {
      process.off('unhandledRejection', onUnhandled);
      logger.$testReset();
      inner._client = undefined;
    }
  });

  test('[queue-t43] a delete that never answers is cut at callTimeoutMs; the slot is freed and the job comes again', async () => {
    const queue = QueueAws.create('half-open')
      .configure({ region: 'us-east-1', callTimeoutMs: 50 })
      .attach();
    const cut: unknown[] = [];
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      _run(
        client: unknown,
        url: string,
        wireName: string,
        message: object,
        options: object,
      ): Promise<void>;
      mapError(e: unknown, op: string): unknown;
    };
    const client = {
      send: (command: unknown, options?: { abortSignal?: AbortSignal }) => {
        if (
          (command as { constructor: { name: string } }).constructor.name !== 'DeleteMessageCommand'
        ) {
          return Promise.resolve({});
        }
        // A half-open socket: only the signal ends it, as the SDK does.
        return new Promise((_resolve, reject) => {
          options?.abortSignal?.addEventListener('abort', () => {
            const aborted = Object.assign(new Error('Request aborted'), {
              name: 'AbortError',
              cause: options.abortSignal?.reason as unknown,
            });
            cut.push(aborted);
            reject(aborted);
          });
        });
      },
    };
    inner._client = client;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    try {
      const started = Date.now();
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
      assert.ok(Date.now() - started < 1000);
      assert.equal(cut.length, 1);
      assert.ok(inner.mapError(cut[0], 'delete') instanceof QueueTimeoutError);
    } finally {
      inner._client = undefined;
    }
  });
  test('[queue-t44] a job whose message cannot be kept hidden has its handler stopped before it shows again', async () => {
    vi.useFakeTimers();
    const queue = QueueAws.create('fenced').configure({ region: 'us-east-1' }).attach();
    const renewals: unknown[] = [];
    const client = {
      send: (command: { constructor: { name: string }; input: Record<string, unknown> }) => {
        if (command.constructor.name === 'ChangeMessageVisibilityCommand') {
          renewals.push(command.input['VisibilityTimeout']);
          if (command.input['VisibilityTimeout'] === 30) {
            return Promise.reject(Object.assign(new Error('throttled'), { name: 'Throttling' }));
          }
        }
        return Promise.resolve({});
      },
    };
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      _run(
        client: unknown,
        url: string,
        wireName: string,
        message: object,
        options: object,
      ): Promise<void>;
    };
    inner._client = client;
    // The SDK the driver loads when it opens.
    inner._sdk = sqs;
    const lines = logger.$testCapture();
    const reasons: unknown[] = [];
    try {
      const run = inner._run(
        client,
        'https://sqs/q',
        'emails_send-fenced',
        {
          MessageId: 'm1',
          ReceiptHandle: 'r1',
          Body: JSON.stringify({ v: '{}', h: {}, r: 3, d: 1000, b: false }),
          Attributes: { ApproximateReceiveCount: '1' },
        },
        {
          queue: 'emails.send-fenced',
          concurrency: 1,
          onJob: (job: { leaseLost?: AbortSignal }) =>
            new Promise((resolve) => {
              job.leaseLost?.addEventListener('abort', () => {
                reasons.push(job.leaseLost?.reason as unknown);
                resolve({ isOk: false, error: job.leaseLost?.reason as unknown, isFinal: false });
              });
            }),
        },
      );
      // Renewals every 10 s fail; at 20 s none worked for the visibility (30 s) less one beat.
      await vi.advanceTimersByTimeAsync(10_500);
      assert.equal(reasons.length, 0);
      await vi.advanceTimersByTimeAsync(10_000);
      await run;
      assert.equal(reasons.length, 1);
      assert.ok(reasons[0] instanceof QueueUnavailableError);
      assert.equal(
        lines.filter(
          (l) => l.message === 'an sqs job could not be kept hidden; its handler is stopped',
        ).length,
        1,
      );
    } finally {
      logger.$testReset();
      inner._client = undefined;
      vi.useRealTimers();
    }
  });
});

describe('FIFO queues', () => {
  test('[queue-t274] the jobs of a FIFO queue go in one group, each with a deduplication id of its own, so equal bodies are never dropped', async () => {
    const queue = QueueAws.create('fifo')
      .configure({ region: 'us-east-1', fifoQueues: ['orders.settle'] })
      .attach();
    const created: Record<string, unknown>[] = [];
    const entries: Record<string, unknown>[] = [];
    const fake = fakeSqs((name, input) => {
      if (name === 'CreateQueueCommand') {
        created.push(input);
        return { QueueUrl: 'https://sqs/orders_settle.fifo' };
      }
      const sent = input['Entries'] as ({ Id: string } & Record<string, unknown>)[];
      entries.push(...sent);
      return {
        Successful: sent.map((e) => ({ Id: e.Id, MessageId: `m${String(entries.length)}${e.Id}` })),
      };
    });
    const inner = queue as unknown as {
      _client: unknown;
      _sdk: unknown;
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
    inner._sdk = sqs;
    const job = {
      value: '{"order":7}',
      headers: {},
      delayMs: 0,
      priority: 0,
      retries: 0,
      retryDelayMs: 0,
      isBackoff: false,
    };
    // The same body three times: twice in one batch, once in another add.
    await inner.enqueue('orders.settle', [job, job]);
    await inner.enqueue('orders.settle', [job]);
    inner._client = undefined;
    testMatch.like(created, [
      { QueueName: 'orders_settle.fifo', Attributes: { FifoQueue: 'true' } },
    ]);
    assert.equal(entries.length, 3);
    testMatch.same(
      entries.map((e) => e['MessageGroupId']),
      ['orders.settle', 'orders.settle', 'orders.settle'],
    );
    const ids = entries.map((e) => e['MessageDeduplicationId']);
    assert.ok(ids.every((i) => typeof i === 'string' && i !== ''));
    assert.equal(new Set(ids).size, 3);
  });
});
