import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  BadRequestError,
  config,
  DeveloperError,
  envSource,
  registry,
  Sealed,
  ServiceUnavailableError,
  stereotypes,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  QueueAuthenticationError,
  QueueBatchError,
  QueueJobRejectedError,
  queues,
  QueueTimeoutError,
  QueueUnavailableError,
} from '@leyyo/queue';
import { QUEUE_AWS_CONFIG, QueueAws, QueueAwsConfig } from '@leyyo/queue-aws';

afterEach(() => {
  config.$testReset();
  vi.unstubAllEnvs();
  queues.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting, and SQS says what it lacks', () => {
    const queue = QueueAws.create('early').configure({ region: 'us-east-1' }).attach();
    expect(queue.isConnected).toBe(false);
    expect([queue.hasProgress, queue.hasPriority, queue.hasJobState, queue.hasUniqueKey]).toEqual([
      false,
      false,
      false,
      false,
    ]);
    expect(() => queue.native).toThrow(DeveloperError);
    expect(stereotypes.of(queue)?.sub).toBe('sqs');
  });
});

describe('[3.2] config', () => {
  it('[3.2.1] QUEUE_AWS_* wins over the SDK variables, which are aliases', () => {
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
    expect(main.$leyyo.options()).toMatchObject({
      region: 'eu-west-1',
      endpoint: 'http://sqs:9324',
      retries: 5,
    });
    expect(jobs.$leyyo.options()).toMatchObject({ region: 'eu-central-1' });
  });

  it('[3.2.2] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
    const sealed = registry.get(Sealed);
    const fields: (keyof QueueAwsConfig)[] = [
      'region',
      'endpoint',
      'isBaggageTrusted',
      'retries',
      'retryDelayMs',
      'isBackoff',
    ];
    expect(fields.filter((f) => registry.has(QueueAwsConfig, sealed, f))).toEqual([
      'region',
      'endpoint',
      'isBaggageTrusted',
    ]);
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

describe('[3.3] failures of SQS', () => {
  it('[3.3.1] a batch that fails after others were sent says which jobs are in the queue', async () => {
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
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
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
    expect(ids.slice(0, 10)).toEqual(Array.from({ length: 10 }, (_, i) => `m${String(i)}`));
    expect(ids.slice(10)).toEqual(['', '']);
  });

  it('[3.3.2] a receive that fails waits longer each time, and a missing queue is looked up again', async () => {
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
      work: (options: object) => Promise<{ stop: () => Promise<void> }>;
    };
    inner._client = fake;
    const processor = await inner.work({
      queue: 'emails.send-later',
      concurrency: 1,
      onJob: () => Promise.resolve({ isOk: true }),
    });
    const created = fake.calls.filter((c) => c === 'CreateQueueCommand').length;
    // 1 s after the first failure, 2 s after the second: two receives in 1.5 s.
    await testTool.settle(1500);
    expect(receives).toBe(2);
    expect(fake.calls.filter((c) => c === 'CreateQueueCommand').length).toBeGreaterThan(created);
    await processor.stop();
    inner._client = undefined;
  });

  it('[3.3.3] refused credentials and throttled calls fail the call only, not the connection', async () => {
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
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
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
    expect(await add('AccessDeniedException')).toBeInstanceOf(QueueAuthenticationError);
    expect(await add('InvalidClientTokenId')).toBeInstanceOf(QueueAuthenticationError);
    expect(await add('ThrottlingException')).toBeInstanceOf(QueueTimeoutError);
    expect(await add('InternalError')).toBeInstanceOf(QueueUnavailableError);
    inner._client = undefined;
  });

  it('[3.3.4] entries SQS refused as sent are QueueJobRejectedError (400), entries it failed on its side QueueBatchError; neither marks the connection down', async () => {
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
      enqueue: (queue: string, jobs: readonly object[]) => Promise<string[]>;
    };
    inner._client = fake;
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
    expect(rejected).toBeInstanceOf(QueueJobRejectedError);
    expect(rejected).toBeInstanceOf(BadRequestError);
    expect((rejected as QueueJobRejectedError).params).toMatchObject({
      reasons: ['InvalidParameterValue'],
      ids: ['m0', ''],
    });
    const failed = await add('InternalError', false);
    expect(failed).toBeInstanceOf(QueueBatchError);
    expect(failed).not.toBeInstanceOf(ServiceUnavailableError);
    expect((failed as QueueBatchError).params).toMatchObject({ ids: ['m0', ''] });
    inner._client = undefined;
  });
});

describe('[3.4] queues and timed-out jobs', () => {
  it('[3.4.1] the failed queue keeps its jobs 14 days, the SQS maximum', async () => {
    const queue = QueueAws.create('retention').configure({ region: 'us-east-1' }).attach();
    const created: Record<string, unknown>[] = [];
    const fake = fakeSqs((name, input) => {
      if (name === 'CreateQueueCommand') {
        created.push(input);
      }
      return { QueueUrl: 'https://sqs/q' };
    });
    const inner = queue as unknown as { _client: unknown; _url(name: string): Promise<string> };
    inner._client = fake;
    await inner._url('emails_send-welcome--failed');
    await inner._url('emails_send-welcome');
    inner._client = undefined;
    expect(created[0]).toEqual({
      QueueName: 'emails_send-welcome--failed',
      Attributes: { MessageRetentionPeriod: '1209600' },
    });
    expect(created[1]).toEqual({ QueueName: 'emails_send-welcome' });
  });

  it('[3.4.2] a timed-out job that still runs keeps its slot after it is settled', async () => {
    const queue = QueueAws.create('overrun').configure({ region: 'us-east-1' }).attach();
    const fake = fakeSqs(() => ({}));
    const inner = queue as unknown as {
      _client: unknown;
      _run(
        client: unknown,
        url: string,
        wireName: string,
        message: object,
        options: object,
      ): Promise<void>;
    };
    inner._client = fake;
    let end: () => void = () => undefined;
    const overrun = new Promise<void>((resolve) => {
      end = resolve;
    });
    let isDone = false;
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
            Promise.resolve({ isOk: false, error: new Error('timeout'), isFinal: false, overrun }),
        },
      )
      .then(() => {
        isDone = true;
      });
    await testTool.settle(20);
    // Settled (hidden for its next try), but the slot is still taken.
    expect(fake.calls).toContain('ChangeMessageVisibilityCommand');
    expect(isDone).toBe(false);
    end();
    await run;
    inner._client = undefined;
    expect(isDone).toBe(true);
  });

  it('[3.4.3] a failed queue made before with another retention is given the 14 days', async () => {
    const queue = QueueAws.create('older').configure({ region: 'us-east-1' }).attach();
    const sent: [string, Record<string, unknown>][] = [];
    const fake = fakeSqs((name, input) => {
      sent.push([name, input]);
      if (name === 'CreateQueueCommand') {
        throw Object.assign(new Error('exists with other attributes'), { name: 'QueueNameExists' });
      }
      return { QueueUrl: 'https://sqs/failed' };
    });
    const inner = queue as unknown as { _client: unknown; _url(name: string): Promise<string> };
    inner._client = fake;
    expect(await inner._url('emails_send-welcome--failed')).toBe('https://sqs/failed');
    inner._client = undefined;
    expect(sent.slice(1)).toEqual([
      ['GetQueueUrlCommand', { QueueName: 'emails_send-welcome--failed' }],
      [
        'SetQueueAttributesCommand',
        { QueueUrl: 'https://sqs/failed', Attributes: { MessageRetentionPeriod: '1209600' } },
      ],
    ]);
  });
});
