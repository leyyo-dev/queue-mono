import { BaseError, DeveloperError, logger } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import { CacheIoredis, Redis, type RedisOptions } from '@leyyo/cache-ioredis';
import {
  MAX_PRIORITY,
  QueueBase,
  QueueSetup,
  type JobInfo,
  type JobState,
  type QueueSettings,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import {
  Queue as BullQueue,
  UnrecoverableError,
  Worker as BullWorker,
  type JobsOptions,
} from 'bullmq';
import { QueueBullmqConfig, type QueueBullmqOptions } from './config/bullmq.config.ts';

/** The library's own options of `.native(...)`: those of the ioredis connection. */
export type QueueBullmqNative = RedisOptions;

/**
 * The setup of `QueueBullmq`: `.configure(...)`, `.native(...)` with the options of ioredis for its
 * own connection, `.attach()`.
 */
export class QueueBullmqSetup extends QueueSetup<
  QueueBullmq,
  QueueBullmqOptions,
  QueueBullmqOptions,
  QueueBullmqNative
> {}

/** The ioredis client of the connection: a `Cluster` when the cache connection is a Redis Cluster. */
type RedisClient = CacheIoredis['native'];

/** A running worker with the Redis connection made for it. */
interface Running {
  readonly worker: BullWorker;
  readonly client: RedisClient;
}

const log = logger.named('leyyo.queue.bullmq');

/** The Leyyo state of a BullMQ state; `unknown` (no such job) has none. */
const STATES: Readonly<Record<string, JobState>> = {
  waiting: 'waiting',
  wait: 'waiting',
  prioritized: 'waiting',
  'waiting-children': 'waiting',
  delayed: 'delayed',
  active: 'active',
  completed: 'completed',
  failed: 'failed',
};

/**
 * A job queue on BullMQ, in Redis, over a connection of `@leyyo/cache-ioredis`:
 * `QueueBullmq.create().configure(QUEUE_BULLMQ_CONFIG).attach()` reads `QUEUE_BULLMQ_*`,
 * `.configure({ url })` takes the options. At bootstrap it shares an attached `CacheIoredis` with
 * the same `url` and `prefix` (and no `.native(...)`), or opens one of its own with the code of
 * `@leyyo/cache-ioredis`. Adding jobs and reading them use that connection;
 * every worker gets a copy of it of its own, which waits for jobs without a retry limit, and
 * BullMQ copies it once more for its blocking reads. Retries, delays and priorities are BullMQ's;
 * a job that fails for good stays in its failed set.
 */
export class QueueBullmq extends QueueBase<RedisClient, QueueBullmqOptions> {
  private readonly _library: QueueBullmqNative | undefined;
  private _connection: CacheIoredis | undefined;
  private _isOwned = false;
  private readonly _queues = new Map<string, BullQueue>();
  private readonly _running = new Set<Running>();

  /** The setup of a BullMQ queue connection. */
  static create(name?: string): QueueBullmqSetup {
    return new QueueBullmqSetup(
      name,
      (settings, n, library) => new QueueBullmq(n, settings, library),
      QueueBullmqConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueBullmqOptions, QueueBullmqOptions>,
    library: QueueBullmqNative | undefined,
  ) {
    super('bullmq', name, settings, library);
    this._library = library;
  }

  /**
   * The ioredis client of the Redis connection.
   * @throws {DeveloperError} `leyyo.queue.not-open` before `connect`.
   */
  get native(): RedisClient {
    return this._ready().native;
  }

  /** Whether the Redis connection is open. */
  get isConnected(): boolean {
    return this._connection?.isConnected === true;
  }

  /**
   * Shares an attached ioredis connection with the same parameters, or opens one of its own.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.queue.ambiguous-share` when several attached connections match,
   * `leyyo.queue.bullmq.proxy` when the shared connection stands behind a proxy (`.proxy()`).
   */
  protected async open(): Promise<void> {
    if (this._connection !== undefined) {
      return;
    }
    const { url, prefix } = this.resolved();
    const setup = CacheIoredis.create(this.name).configure({ url, prefix });
    const own = (this._library === undefined ? setup : setup.native(this._library)).$leyyo.build();
    const attached = cache.list().filter((c): c is CacheIoredis => c instanceof CacheIoredis);
    const shared = this.shareOf(own, attached);
    const connection = shared ?? own;
    if (connection.topology === 'proxy') {
      throw new DeveloperError(
        'leyyo.queue.bullmq.proxy',
        'BullMQ cannot run behind a Redis proxy',
        {
          queue: this.name,
          connection: connection.name,
          hint: 'BullMQ runs every change of a job in MULTI and Lua scripts over several keys; a proxy such as Twemproxy supports neither. The queue shares this cache connection, which was set up with .proxy().',
          fix: 'Point the queue at a single Redis, Sentinel or a Redis Cluster: give it a URL of its own (it then opens its own connection), or share a CacheIoredis set up without .proxy() (or with .cluster()).',
        },
      );
    }
    if (shared !== undefined) {
      this.markShared('cache', shared.name);
    }
    // A shared connection may not be open yet when this host starts first; opening it again is
    // nothing, and its own host closes it.
    await connection.connect();
    this._connection = connection;
    this._isOwned = shared === undefined;
  }

  protected async disconnect(): Promise<void> {
    const queues = [...this._queues.values()];
    this._queues.clear();
    const connection = this._connection;
    const isOwned = this._isOwned;
    this._connection = undefined;
    this._isOwned = false;
    await Promise.allSettled(queues.map((q) => q.close()));
    // A shared connection belongs to its own host; only the one the queue opened is closed.
    if (isOwned) {
      await connection?.close();
    }
  }

  protected async sendPing(): Promise<void> {
    await this._ready().native.ping();
  }

  protected async enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const added = await this._queue(queue).addBulk(
      jobs.map((j) => ({ name: queue, data: { h: j.headers, v: j.value }, opts: this._opts(j) })),
    );
    return added.map((j) => j.id ?? '');
  }

  protected async findJob(queue: string, id: string): Promise<JobInfo | undefined> {
    const job = await this._queue(queue).getJob(id);
    if (job === undefined) {
      return undefined;
    }
    const state = STATES[await job.getState()];
    if (state === undefined) {
      return undefined;
    }
    const progress = typeof job.progress === 'number' ? job.progress : undefined;
    return {
      queue,
      id,
      state,
      // Tries started, the running one included; BullMQ counts `attemptsMade` only after a failure.
      attempts: job.attemptsStarted,
      ...(progress === undefined ? {} : { progress }),
    };
  }

  protected work(options: WireProcessOptions): Promise<WireProcessor> {
    const native = this._ready().native;
    // A worker blocks its connection, so it gets one of its own; BullMQ needs no retry limit.
    const client: RedisClient =
      native instanceof Redis
        ? native.duplicate({ maxRetriesPerRequest: null, enableOfflineQueue: true })
        : native.duplicate(undefined, {
            enableOfflineQueue: true,
            redisOptions: { maxRetriesPerRequest: null },
          });
    const worker = new BullWorker<{ h: Record<string, string>; v: string }>(
      this._bullName(options.queue),
      async (job) => {
        const outcome = await options.onJob({
          id: job.id ?? '',
          value: job.data.v,
          headers: job.data.h,
          attempt: job.attemptsMade + 1,
          retries: (job.opts.attempts ?? 1) - 1,
          setProgress: (percent) => job.updateProgress(percent),
        });
        if (outcome.isOk) {
          return;
        }
        if (outcome.isFinal) {
          throw new UnrecoverableError(this._nameOf(outcome.error));
        }
        throw outcome.error instanceof Error ? outcome.error : BaseError.from(outcome.error);
      },
      { ...this._prefix(), connection: client, concurrency: options.concurrency },
    );
    worker.on('error', (e) => {
      log.warn('a bullmq worker failed', e, { queue: this.name, name: options.queue });
    });
    const running: Running = { worker, client };
    this._running.add(running);
    return Promise.resolve({
      stop: async () => {
        if (this._running.delete(running)) {
          try {
            await worker.close();
          } finally {
            client.disconnect();
          }
        }
      },
    });
  }

  /** The BullMQ options of a job: tries, waits and priority. */
  private _opts(job: WireJob): JobsOptions {
    return {
      attempts: job.retries + 1,
      backoff: { type: job.isBackoff ? 'exponential' : 'fixed', delay: job.retryDelayMs },
      // BullMQ runs a lower number first and a job without one before every prioritized job, so
      // every job gets one: 1 for the highest Leyyo priority, MAX_PRIORITY + 1 for 0.
      priority: MAX_PRIORITY + 1 - job.priority,
      ...(job.delayMs === 0 ? {} : { delay: job.delayMs }),
      // Simple deduplication: the key is held until the job completes or fails.
      ...(job.key === undefined ? {} : { deduplication: { id: job.key } }),
    };
  }

  /** The BullMQ queue of a name, made once and closed with the connection. */
  private _queue(name: string): BullQueue {
    let found = this._queues.get(name);
    if (found === undefined) {
      found = new BullQueue(this._bullName(name), {
        ...this._prefix(),
        connection: this._ready().native,
      });
      found.on('error', (e) => {
        log.warn('a bullmq queue failed', e, { queue: this.name, name });
      });
      this._queues.set(name, found);
    }
    return found;
  }

  /**
   * The name BullMQ gets for a Leyyo queue: hash-tagged, `{orders.send}`, so every key of the queue
   * (`bull:{orders.send}:wait`, ...) is in one hash slot of a Redis Cluster, as its Lua scripts
   * need, and each queue in a slot of its own. On a single server the tag changes nothing. Only
   * BullMQ sees it; errors, logs, metrics, hooks and jobs keep the plain name. The base refuses a
   * name with braces (`leyyo.queue.invalid-queue`) before it gets here.
   */
  private _bullName(queue: string): string {
    return `{${queue}}`;
  }

  /** BullMQ's key prefix, when the options give one. */
  private _prefix(): { prefix?: string } {
    const { keyPrefix } = this.resolved();
    return keyPrefix === undefined ? {} : { prefix: keyPrefix };
  }

  private _nameOf(error: unknown): string {
    return error instanceof Error ? error.name : typeof error;
  }

  private _ready(): CacheIoredis {
    if (this._connection === undefined) {
      throw new DeveloperError(
        'leyyo.queue.not-open',
        'The BullMQ queue works once it is connected',
        {
          queue: this.name,
          hint: 'The Redis connection exists only while the queue connection is open: QueueHost opens it at bootstrap and closes it at shutdown.',
          fix: 'Use the connection (and .native) after the application has started, not in a constructor or at import; a script awaits connect() first.',
        },
      );
    }
    return this._connection;
  }
}
