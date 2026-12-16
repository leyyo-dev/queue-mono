import { randomUUID } from 'node:crypto';
import { connections, DeveloperError, logger } from '@leyyo/core';
import {
  QueueAuthenticationError,
  QueueBatchError,
  QueueBase,
  QueueJobRejectedError,
  QueueSetup,
  QueueQuotaError,
  QueueTimeoutError,
  QueueUnavailableError,
  type JobInfo,
  type JobOutcome,
  type QueueErrorClass,
  type QueueCache,
  type QueueSettings,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import { awsCredentials } from '@leyyo/cloud-aws';
import { retryTool } from '@leyyo/util-retry';
import type * as Sqs from '@aws-sdk/client-sqs';
import type { Message, SQSClient, SQSClientConfig } from '@aws-sdk/client-sqs';
import { QueueAwsConfig, type QueueAwsOptions } from './config/aws.config.ts';

/** The library's own options of `.native(...)`: credentials, retries, handlers of the client. */
export type QueueAwsNative = SQSClientConfig;

/**
 * The setup of `QueueAws`: `.configure(...)`, `.native(...)` with the options of the SQS client
 * (the `region` and `endpoint` of the options win), `.attach()`.
 */
export class QueueAwsSetup extends QueueSetup<
  QueueAws,
  QueueAwsOptions,
  QueueAwsOptions,
  QueueAwsNative
> {}

/** The body of an SQS message: the job with its tries, since SQS keeps no options per message. */
interface Envelope {
  /** Headers. */
  readonly h: Record<string, string>;
  /** The payload as JSON. */
  readonly v: string;
  /** Retries. */
  readonly r: number;
  /** The wait before the first new try, in milliseconds. */
  readonly d: number;
  /** Whether the wait doubles. */
  readonly b: boolean;
}

/** A copy of a job that failed for good, in the queue's `--failed` queue. */
interface FailedEnvelope extends Envelope {
  /** The FQN of the error's class, or its name without one (`failedReasonOf`). */
  readonly e: string;
  /** The tries made. */
  readonly a: number;
}

/** The longest delay SQS takes, in seconds. */
const MAX_DELAY_SECONDS = 900;
/** The longest a message stays hidden, in seconds. */
const MAX_VISIBILITY_SECONDS = 43_200;
/** How long a received job stays hidden; renewed while it runs. */
const VISIBILITY_SECONDS = 30;
/** How often the hiding of a running job is renewed. */
const HEARTBEAT_MS = 10_000;
/** How long a receive waits for messages (long polling). */
const WAIT_SECONDS = 20;
/** The time limit of a call without `callTimeoutMs`, as in the base (`dsr.10.3`). */
const CALL_TIMEOUT_MS = 120_000;
/** The longest queue name SQS takes. */
const MAX_NAME = 80;
/** SQS sends at most 10 messages in one call. */
const BATCH = 10;
const FAILED = '--failed';
/** How long the failed queue keeps a job, in seconds: 14 days, the most SQS keeps one. */
const FAILED_RETENTION_SECONDS = 1_209_600;
/** The suffix SQS gives the name of a FIFO queue. */
const FIFO = '.fifo';

const log = logger.named('leyyo.queue.QueueAws');

/** Whether SQS answered that the queue does not exist (it was deleted, or its URL is stale). */
const isMissingQueue = (e: unknown): boolean =>
  typeof e === 'object' && e !== null && (e as { name?: unknown }).name === 'QueueDoesNotExist';

/** The names of the SDK's errors for refused credentials, signatures or grants. */
const AUTH_NAMES = new Set([
  'AccessDenied',
  'AccessDeniedException',
  'ExpiredToken',
  'ExpiredTokenException',
  'IncompleteSignature',
  'InvalidClientTokenId',
  'InvalidSecurity',
  'InvalidSecurityToken',
  'MissingAuthenticationToken',
  'NotAuthorized',
  'SignatureDoesNotMatch',
  'UnrecognizedClientException',
]);

/** The names of the SDK's errors for a call SQS throttled or a quota it reached. */
const QUOTA_NAMES = new Set([
  'KmsThrottled',
  'OverLimit',
  'RequestThrottled',
  'ThrottlingException',
  'Throttling',
]);

/** The names of the SDK's errors for a call that ran out of time. */
const TIMEOUT_NAMES = new Set(['RequestTimeout', 'RequestTimeoutException', 'TimeoutError']);

/**
 * A job queue on Amazon SQS: `QueueAws.create().configure(QUEUE_AWS_CONFIG).attach()` reads `QUEUE_AWS_*`,
 * `.configure({ region })` takes the options. A Leyyo queue is an
 * SQS standard queue of the same name with `_` for `.` (`emails.send-welcome` →
 * `emails_send-welcome`), created when it is first used; a job that fails for good is moved to
 * `<name>--failed`. Retries and their waits are kept in the message and done by hiding it again;
 * a running job stays hidden while it runs. SQS has no priorities, no progress and no way to read
 * a job, delays are whole seconds up to 15 minutes, and a job may now and then run twice (standard
 * queues deliver at least once). A queue of `fifoQueues` is a FIFO queue (`<name>.fifo`): its jobs
 * come in the order they were added, each once, and none is delayed.
 */
export class QueueAws extends QueueBase<SQSClient, QueueAwsOptions> {
  private readonly _library: QueueAwsNative;
  private _client: SQSClient | undefined;
  /** The SQS module of the AWS SDK, loaded on the first open (`_sqs`). */
  private _sdk: typeof Sqs | undefined;
  /** The URLs of the SQS queues, so a queue is looked up once (`maxQueues` of them). */
  private readonly _urls: QueueCache<string> = this.queueCache('queue URLs');

  /** The setup of an SQS queue connection. */
  static create(name?: string): QueueAwsSetup {
    return new QueueAwsSetup(
      name,
      (settings, n, library) => new QueueAws(n, settings, library),
      QueueAwsConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueAwsOptions, QueueAwsOptions>,
    library: QueueAwsNative | undefined,
  ) {
    super('sqs', name, settings, library);
    this._library = library ?? {};
  }

  /** SQS keeps no progress. */
  override readonly hasProgress: boolean = false;
  /** SQS takes messages in no order of priority. */
  override readonly hasPriority: boolean = false;
  /** SQS cannot read a message by its id. */
  override readonly hasJobState: boolean = false;
  /** Standard queues keep no unique keys (FIFO queues dedupe for 5 minutes only). */
  override readonly hasUniqueKey: boolean = false;
  /** SQS delays a message at most 15 minutes (`DelaySeconds` up to 900). */
  override readonly maxDelayMs: number | undefined = MAX_DELAY_SECONDS * 1000;

  /**
   * The SQS client.
   * @throws {DeveloperError} `leyyo.queue.not-open` before `connect`.
   */
  get native(): SQSClient {
    return this._ready();
  }

  /** Whether the client is made and answered. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /**
   * Makes the client and asks SQS for an answer, so a wrong address or account fails at start. The
   * region, the endpoint and the credentials of the options win over those of `.native(...)`.
   * @throws {ConfigLoadError} when the config of the connection is wrong.
   * @throws {DeveloperError} `leyyo.cloud.aws.*` when the credential options don't fit together.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._client !== undefined) {
      return;
    }
    const options = this.resolved();
    const { region, endpoint } = options;
    const credentials = awsCredentials.sdkProviderOf(options);
    for (const [key, value] of [
      ['region', region],
      ['endpoint', endpoint],
      ['credentials', credentials],
    ] as const) {
      if (value !== undefined && this._library[key] !== undefined) {
        log.warn('an option of .native(...) is overridden by the options', {
          option: key,
          queue: this.name,
        });
      }
    }
    // Loaded on the first open: an application whose connection never opens never loads the SDK.
    this._sdk ??= await import('@aws-sdk/client-sqs');
    signal?.throwIfAborted();
    const client = new this._sdk.SQSClient({
      ...this._library,
      ...(region === undefined ? {} : { region }),
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentials === undefined ? {} : { credentials }),
    });
    const canceled = Promise.withResolvers<never>();
    const onAbort = (): void => {
      canceled.reject(
        new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
      );
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      const probe = Promise.resolve().then(() => {
        signal?.throwIfAborted();
        return client.send(
          new this._sqs.ListQueuesCommand({ MaxResults: 1 }),
          signal === undefined ? undefined : { abortSignal: signal },
        );
      });
      await Promise.race([probe, canceled.promise]);
      signal?.throwIfAborted();
    } catch (e) {
      client.destroy();
      if (signal?.aborted) {
        throw new QueueUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      throw e;
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
    this._client = client;
  }

  protected disconnect(): Promise<void> {
    this._client?.destroy();
    this._client = undefined;
    this._urls.clear();
    return Promise.resolve();
  }

  protected async sendPing(): Promise<void> {
    await this._ready().send(new this._sqs.ListQueuesCommand({ MaxResults: 1 }));
  }

  protected async enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const isFifo = this._isFifo(queue);
    const delays = jobs.map((j) => this._delayOf(j, isFifo));
    const client = this._ready();
    const url = await this._url(this._mainName(queue));
    // The id of every job sent so far by its place, '' for one not sent: a failed batch says which
    // jobs are in the queue already, so a caller never adds them twice.
    const ids: string[] = jobs.map(() => '');
    for (let from = 0; from < jobs.length; from += BATCH) {
      const part = jobs.slice(from, from + BATCH);
      let result;
      try {
        result = await client.send(
          new this._sqs.SendMessageBatchCommand({
            QueueUrl: url,
            Entries: part.map((j, index) => ({
              Id: String(index),
              MessageBody: JSON.stringify(this._envelope(j)),
              DelaySeconds: delays[from + index] ?? 0,
              // One group per queue keeps the order of the whole queue; a new id per job keeps SQS
              // from dropping a job as a duplicate of one with the same body.
              ...(isFifo ? { MessageGroupId: queue, MessageDeduplicationId: randomUUID() } : {}),
            })),
          }),
        );
      } catch (e) {
        throw this.mapError(e, 'add', { name: queue, ids });
      }
      for (const sent of result.Successful ?? []) {
        ids[from + Number(sent.Id)] = sent.MessageId ?? '';
      }
      const failed = result.Failed ?? [];
      if (failed.length > 0) {
        // Entries SQS refused as they were sent fail again as they are (400); entries it failed on
        // its side fail this call only: neither marks the connection down.
        const cls = failed.some((f) => f.SenderFault === true)
          ? QueueJobRejectedError
          : QueueBatchError;
        throw new cls({
          connection: this.name,
          driver: this.tech,
          op: 'add',
          name: queue,
          reasons: failed.map((f) => f.Code ?? ''),
          ids,
        });
      }
    }
    return ids;
  }

  protected override errorClassOf(e: unknown): QueueErrorClass | undefined {
    const name = typeof e === 'object' && e !== null ? (e as { name?: unknown }).name : undefined;
    if (typeof name !== 'string') {
      return undefined;
    }
    return AUTH_NAMES.has(name)
      ? QueueAuthenticationError
      : QUOTA_NAMES.has(name)
        ? QueueQuotaError
        : TIMEOUT_NAMES.has(name) || QueueAws._isLimitAbort(e as object, name)
          ? QueueTimeoutError
          : undefined;
  }

  /**
   * Whether the SDK aborted a call at its time limit (`_limitOf`): an `AbortError` caused by the
   * `TimeoutError` of `AbortSignal.timeout`.
   */
  private static _isLimitAbort(e: object, name: string): boolean {
    const cause = (e as { readonly cause?: unknown }).cause;
    return (
      name === 'AbortError' &&
      typeof cause === 'object' &&
      cause !== null &&
      (cause as { readonly name?: unknown }).name === 'TimeoutError'
    );
  }

  /**
   * The signal of one call a worker makes on its own (outside `bounded`): aborted after
   * `callTimeoutMs` plus `extraMs` (`dsr.10.3`), and by `stopping` when given. The SDK has no
   * socket timeout by default, so a call on a half-open connection would hold the worker's loop or
   * the slot of its job forever. A settle is never cut by a stop, only by the limit.
   */
  private _limitOf(extraMs: number, stopping?: AbortSignal): AbortSignal {
    const timeoutMs = this.resolved().callTimeoutMs ?? CALL_TIMEOUT_MS;
    if (timeoutMs === 0) {
      // No limit: only the stop ends it, or nothing.
      return stopping ?? new AbortController().signal;
    }
    const limit = AbortSignal.timeout(timeoutMs + extraMs);
    return stopping === undefined ? limit : AbortSignal.any([stopping, limit]);
  }

  protected readJob(): Promise<JobInfo | undefined> {
    // Never called: the base refuses `findJob` when `hasJobState` is false.
    return Promise.resolve(undefined);
  }

  protected async work(options: WireProcessOptions): Promise<WireProcessor> {
    const client = this._ready();
    const wireName = this._wireName(options.queue);
    const mainName = this._mainName(options.queue);
    let url = await this._url(mainName);
    await this._url(wireName + FAILED);
    const abort = new AbortController();
    const running = new Set<Promise<void>>();
    // An object, so the loop reads the value stop() writes.
    const state = { isStopped: false };
    const isStopped = (): boolean => state.isStopped;
    // Failed receives in a row: the wait before the next one grows with them.
    let failures = 0;
    const loop = async (): Promise<void> => {
      while (!isStopped()) {
        const free = options.concurrency - running.size;
        if (free === 0) {
          await Promise.race(running);
          continue;
        }
        let messages: Message[];
        try {
          const result = await client.send(
            new this._sqs.ReceiveMessageCommand({
              QueueUrl: url,
              MaxNumberOfMessages: Math.min(BATCH, free),
              WaitTimeSeconds: WAIT_SECONDS,
              VisibilityTimeout: VISIBILITY_SECONDS,
              MessageSystemAttributeNames: ['ApproximateReceiveCount'],
            }),
            // The long poll and callTimeoutMs: a receive on a half-open socket never holds the loop.
            { abortSignal: this._limitOf(WAIT_SECONDS * 1000, abort.signal) },
          );
          if (isStopped()) {
            return;
          }
          messages = result.Messages ?? [];
          if (failures > 0) {
            failures = 0;
            connections.find('queue', this.name)?.report();
          }
        } catch (e) {
          if (isStopped()) {
            return;
          }
          failures++;
          const error = this.mapError(e, 'receive');
          log.warn('receiving from sqs failed', error, { queue: this.name, name: options.queue });
          connections.find('queue', this.name)?.report(error);
          await this.wait(this.retryDelayOf(failures), abort.signal);
          if (isMissingQueue(e) && !isStopped()) {
            // Deleted, or the URL is stale: the queue is looked up (and made) again.
            this._urls.delete(mainName);
            this._urls.delete(wireName + FAILED);
            try {
              url = await this._url(mainName);
              await this._url(wireName + FAILED);
            } catch (lookup) {
              log.warn('the sqs queue could not be found again', lookup, {
                queue: this.name,
                name: options.queue,
              });
            }
          }
          continue;
        }
        for (const message of messages) {
          // Observed at once: a run that fails (its handler rejected) is logged and frees its slot,
          // never an unhandled rejection that ends the loop or the process.
          const run = this._run(client, url, wireName, message, options)
            .catch((e: unknown) => {
              log.error('an sqs job could not be run', e, {
                queue: this.name,
                jobId: message.MessageId,
              });
            })
            .finally(() => {
              running.delete(run);
            });
          running.add(run);
        }
      }
    };
    // Observed at once, like every run: a loop that ends with an error is logged, and the stop
    // still ends.
    const looping = loop().catch((e: unknown) => {
      log.error('an sqs worker stopped', e, { queue: this.name, name: options.queue });
    });
    return {
      // The approximate count of the messages no worker took yet (delayed ones not counted).
      waiting: async (signal) => {
        const out = await client.send(
          new this._sqs.GetQueueAttributesCommand({
            QueueUrl: url,
            AttributeNames: ['ApproximateNumberOfMessages'],
          }),
          { abortSignal: signal },
        );
        return Number(out.Attributes?.ApproximateNumberOfMessages ?? 0);
      },
      stop: async () => {
        state.isStopped = true;
        abort.abort();
        await looping;
        await Promise.all(running);
      },
    };
  }

  /** Runs one message and settles it: deleted, hidden for its next try, or moved to the failed. */
  private async _run(
    client: SQSClient,
    url: string,
    wireName: string,
    message: Message,
    options: WireProcessOptions,
  ): Promise<void> {
    const receipt = message.ReceiptHandle ?? '';
    const envelope = this._open(message.Body ?? '');
    const attempt = Number(message.Attributes?.ApproximateReceiveCount ?? '1');
    // Fencing: when no renewal worked for the visibility less one beat, the message shows up for
    // another worker before the next one; the handler is told (its signal aborts) instead of
    // running the job a second time next to the other.
    const lease = new AbortController();
    const kept = { at: Date.now(), isKeeping: false };
    const isLate = (): boolean => Date.now() - kept.at >= VISIBILITY_SECONDS * 1000 - HEARTBEAT_MS;
    const lose = (): void => {
      clearInterval(heartbeat);
      if (!lease.signal.aborted) {
        log.warn('an sqs job could not be kept hidden; its handler is stopped', {
          queue: this.name,
          jobId: message.MessageId,
        });
        lease.abort(
          new QueueUnavailableError({
            connection: this.name,
            driver: this.tech,
            op: 'keep-hidden',
          }),
        );
      }
    };
    // A plain timer on purpose (CONTRIBUTING, backgroundWork): the lease lives inside this one message's
    // handler and must keep beating inside an edge invocation, where `backgroundWork.every` runs only
    // at the next tick.
    const heartbeat = setInterval(() => {
      if (kept.isKeeping) {
        if (isLate()) {
          lose();
        }
        return;
      }
      kept.isKeeping = true;
      client
        .send(
          new this._sqs.ChangeMessageVisibilityCommand({
            QueueUrl: url,
            ReceiptHandle: receipt,
            VisibilityTimeout: VISIBILITY_SECONDS,
          }),
          // Within half a beat: a renewal that hangs counts as failed before the next one.
          { abortSignal: AbortSignal.timeout(HEARTBEAT_MS / 2) },
        )
        .then(
          () => {
            kept.at = Date.now();
          },
          (e: unknown) => {
            log.warn('keeping an sqs job hidden failed', e, { queue: this.name });
            if (isLate()) {
              lose();
            }
          },
        )
        .finally(() => {
          kept.isKeeping = false;
        });
    }, HEARTBEAT_MS);
    let outcome: JobOutcome;
    try {
      outcome = await options.onJob({
        leaseLost: lease.signal,
        id: message.MessageId ?? '',
        value: envelope?.v ?? '',
        headers: envelope?.h ?? {},
        attempt,
        retries: envelope?.r ?? 0,
      });
      if (!outcome.isOk && outcome.overrun !== undefined) {
        // A timed-out try that still runs keeps its message hidden (the heartbeat goes on) and its
        // place among the running ones: the message is settled once the try ended (or the worker
        // stops), so it never runs twice at once.
        await outcome.overrun;
      }
    } finally {
      clearInterval(heartbeat);
    }
    try {
      // A settle is never cut by a stop, only by callTimeoutMs (`_limitOf`).
      if (outcome.isOk) {
        await client.send(
          new this._sqs.DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: receipt }),
          {
            abortSignal: this._limitOf(0),
          },
        );
      } else if (!outcome.isFinal && envelope !== undefined && attempt <= envelope.r) {
        // The job's own wait before its next try, doubled with its backoff, at most what SQS hides.
        const delayMs = retryTool.delayOf(
          {
            times: envelope.r,
            delayMs: envelope.d,
            isBackoff: envelope.b,
            maxDelayMs: MAX_VISIBILITY_SECONDS * 1000,
            jitter: 'none',
          },
          attempt,
        );
        await client.send(
          new this._sqs.ChangeMessageVisibilityCommand({
            QueueUrl: url,
            ReceiptHandle: receipt,
            VisibilityTimeout: Math.ceil(delayMs / 1000),
          }),
          { abortSignal: this._limitOf(0) },
        );
      } else {
        const failed: FailedEnvelope = {
          ...(envelope ?? { h: {}, v: message.Body ?? '', r: 0, d: 0, b: false }),
          e: this.failedReasonOf(outcome.error),
          a: attempt,
        };
        await client.send(
          new this._sqs.SendMessageCommand({
            QueueUrl: await this._url(wireName + FAILED),
            MessageBody: JSON.stringify(failed),
          }),
          { abortSignal: this._limitOf(0) },
        );
        await client.send(
          new this._sqs.DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: receipt }),
          {
            abortSignal: this._limitOf(0),
          },
        );
      }
    } catch (e) {
      // The message comes back when it is no longer hidden, and runs again.
      log.warn('settling an sqs job failed', e, { queue: this.name, jobId: message.MessageId });
    }
  }

  /** The envelope of a body, or `undefined` when it is not one; the base fails such a job. */
  private _open(body: string): Envelope | undefined {
    try {
      const parsed = JSON.parse(body) as Partial<Envelope> | null;
      return typeof parsed?.v === 'string' && typeof parsed.h === 'object'
        ? (parsed as Envelope)
        : undefined;
    } catch {
      return undefined;
    }
  }

  private _envelope(job: WireJob): Envelope {
    return {
      h: { ...job.headers },
      v: job.value,
      r: job.retries,
      d: job.retryDelayMs,
      b: job.isBackoff,
    };
  }

  /**
   * The delay of a message in whole seconds; the base already refused one above `maxDelayMs`.
   * @throws {DeveloperError} `leyyo.queue.aws.fifo-delay` for a delayed job of a FIFO queue.
   */
  private _delayOf(job: WireJob, isFifo: boolean): number {
    const seconds = Math.ceil(job.delayMs / 1000);
    if (isFifo && seconds > 0) {
      throw new DeveloperError(
        'leyyo.queue.aws.fifo-delay',
        'An SQS FIFO queue delays no single job',
        {
          connection: this.name,
          driver: this.tech,
          delayMs: job.delayMs,
          hint: 'SQS FIFO queues take a delay for the whole queue only, never per message, so a delayed job would break their order.',
          fix: 'Leave delayMs out for this queue, or take the queue out of fifoQueues.',
        },
      );
    }
    return seconds;
  }

  /**
   * The SQS name of a queue: dots become `_`, which Leyyo names never have.
   * @throws {DeveloperError} `leyyo.queue.aws.name-too-long` above 80 characters with `--failed`.
   */
  /** Whether the queue is a FIFO queue of the options. */
  private _isFifo(queue: string): boolean {
    return this.resolved().fifoQueues?.includes(queue) === true;
  }

  /** The SQS name of the queue jobs are added to; `.fifo` at the end for a FIFO queue. */
  private _mainName(queue: string): string {
    return this._wireName(queue) + (this._isFifo(queue) ? FIFO : '');
  }

  private _wireName(queue: string): string {
    const wireName = queue.replaceAll('.', '_');
    if (wireName.length + FAILED.length > MAX_NAME) {
      throw new DeveloperError(
        'leyyo.queue.aws.name-too-long',
        `An SQS queue name is at most ${String(MAX_NAME)} characters, ${FAILED} included`,
        {
          connection: this.name,
          driver: this.tech,
          name: queue,
          hint: `SQS names a queue with at most ${String(MAX_NAME)} characters, and its failed queue adds ${FAILED} to the name.`,
          fix: `Shorten the queue name to at most ${String(MAX_NAME - FAILED.length)} characters, e.g. fewer words in its <domain>.<command>.`,
        },
      );
    }
    return wireName;
  }

  /**
   * The URL of an SQS queue, created when missing (creating an existing one answers its URL). A
   * failed queue keeps its jobs 14 days; one made before with SQS's 4 days (SQS refuses to create
   * it again with other attributes, `QueueNameExists`) is looked up and given the 14 days.
   */
  private async _url(wireName: string): Promise<string> {
    let url = this._urls.get(wireName);
    if (url === undefined) {
      const client = this._ready();
      // SQS keeps a message 4 days by default; failed jobs wait for a person to look at them.
      const retention = { MessageRetentionPeriod: String(FAILED_RETENTION_SECONDS) };
      const isFailed = wireName.endsWith(FAILED);
      try {
        const result = await client.send(
          new this._sqs.CreateQueueCommand({
            QueueName: wireName,
            ...(wireName.endsWith(FIFO) ? { Attributes: { FifoQueue: 'true' } } : {}),
            ...(isFailed ? { Attributes: retention } : {}),
          }),
        );
        url = result.QueueUrl ?? '';
      } catch (e) {
        if (!isFailed || (e as { name?: unknown } | null)?.name !== 'QueueNameExists') {
          throw e;
        }
        const found = await client.send(new this._sqs.GetQueueUrlCommand({ QueueName: wireName }));
        url = found.QueueUrl ?? '';
        await client.send(
          new this._sqs.SetQueueAttributesCommand({ QueueUrl: url, Attributes: retention }),
        );
      }
      this._urls.set(wireName, url);
    }
    return url;
  }

  private _ready(): SQSClient {
    return this.assertOpen(this._client, 'SQS');
  }

  /**
   * The SQS module of the AWS SDK, loaded by `open`.
   * @throws {DeveloperError} `leyyo.queue.not-open` before the first open.
   */
  private get _sqs(): typeof Sqs {
    return this.assertOpen(this._sdk, 'SQS');
  }
}
