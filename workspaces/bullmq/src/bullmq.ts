import { BaseError, DeveloperError, logger } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import { IoRedisCache, type Redis } from '@leyyo/cache-ioredis';
import {
  MAX_PRIORITY,
  Queue,
  QueueSetup,
  type JobInfo,
  type JobState,
  type QueueSetupOptions,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import {
  Queue as BullQueue,
  UnrecoverableError,
  Worker as BullWorker,
  type JobsOptions,
  type KeyPrefixOptions,
} from 'bullmq';

/** The options of `.bullmq(...)`: the BullMQ options Leyyo does not own. */
export type BullMqOptions = KeyPrefixOptions;

/** Options a BullMQ queue setup collects, by setup method. */
export interface BullMqSetupOptions extends QueueSetupOptions {
  readonly redis?: string | IoRedisCache;
  readonly bullmq?: BullMqOptions;
}

/** The setup of `BullMqQueue`: `.redis(...)`, `.bullmq(...)`, `.queue(...)`, `.attach()`. */
export class BullMqSetup extends QueueSetup<BullMqQueue, BullMqSetupOptions> {
  /**
   * The Redis connection of `@leyyo/cache-ioredis` it keeps its jobs in, by its name or itself;
   * `default` when left out.
   */
  redis(connection: string | IoRedisCache): this {
    return this.set('redis', connection);
  }

  /** The options of BullMQ, passed through: the key `prefix` (`bull` by default). */
  bullmq(options: BullMqOptions): this {
    return this.set('bullmq', options);
  }
}

/** A running worker with the Redis connection made for it. */
interface Running {
  readonly worker: BullWorker;
  readonly client: Redis;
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
 * `BullMqQueue.create().redis('main').attach()`. Adding jobs and reading them use that connection;
 * every worker gets a copy of it of its own, which waits for jobs without a retry limit, and
 * BullMQ copies it once more for its blocking reads. Retries, delays and priorities are BullMQ's;
 * a job that fails for good stays in its failed set.
 */
export class BullMqQueue extends Queue<Redis> {
  private readonly _redis: string | IoRedisCache | undefined;
  private readonly _bullmq: BullMqOptions;
  private _resolved: IoRedisCache | undefined;
  private readonly _queues = new Map<string, BullQueue>();
  private readonly _running = new Set<Running>();

  /** The setup of a BullMQ queue connection. */
  static create(name?: string): BullMqSetup {
    return new BullMqSetup(name, (o, n) => new BullMqQueue(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<BullMqSetupOptions>) {
    super('bullmq', name, options.queue);
    this._redis = options.redis;
    this._bullmq = options.bullmq ?? {};
  }

  /**
   * The ioredis client of the Redis connection.
   * @throws {DeveloperError} `leyyo.queue.bullmq.not-connected` before `connect`.
   */
  get native(): Redis {
    return this._ready().native;
  }

  /** Whether the Redis connection is open. */
  get isConnected(): boolean {
    return this._resolved?.isConnected === true;
  }

  /**
   * Opens the Redis connection when it is not open.
   * @throws {DeveloperError} `leyyo.cache.not-found` when there is no connection of the name,
   * `leyyo.queue.bullmq.not-ioredis` when it is not one of `@leyyo/cache-ioredis`.
   */
  async connect(): Promise<void> {
    if (this._resolved !== undefined) {
      return;
    }
    const connection = this._redis instanceof IoRedisCache ? this._redis : cache.get(this._redis);
    if (!(connection instanceof IoRedisCache)) {
      throw new DeveloperError(
        'leyyo.queue.bullmq.not-ioredis',
        'BullMQ runs on a connection of @leyyo/cache-ioredis',
        { queue: this.name, cache: connection.name, tech: connection.tech },
      );
    }
    await connection.connect();
    this._resolved = connection;
  }

  protected async disconnect(): Promise<void> {
    const queues = [...this._queues.values()];
    this._queues.clear();
    this._resolved = undefined;
    // The Redis connection belongs to its own host; only the BullMQ queues are closed.
    await Promise.allSettled(queues.map((q) => q.close()));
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
      attempts: job.attemptsMade + (state === 'active' ? 1 : 0),
      ...(progress === undefined ? {} : { progress }),
    };
  }

  protected work(options: WireProcessOptions): Promise<WireProcessor> {
    const client = this._ready().native.duplicate({
      maxRetriesPerRequest: null,
      enableOfflineQueue: true,
    });
    const worker = new BullWorker<{ h: Record<string, string>; v: string }>(
      options.queue,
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
      { ...this._bullmq, connection: client, concurrency: options.concurrency },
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
      found = new BullQueue(name, { ...this._bullmq, connection: this._ready().native });
      found.on('error', (e) => {
        log.warn('a bullmq queue failed', e, { queue: this.name, name });
      });
      this._queues.set(name, found);
    }
    return found;
  }

  private _nameOf(error: unknown): string {
    return error instanceof Error ? error.name : typeof error;
  }

  private _ready(): IoRedisCache {
    if (this._resolved === undefined) {
      throw new DeveloperError(
        'leyyo.queue.bullmq.not-connected',
        'The BullMQ queue works once it is connected',
        { queue: this.name },
      );
    }
    return this._resolved;
  }
}
