import { backgroundWork, closing, DeveloperError, logger, type StopWork } from '@leyyo/core';
import { cache, CacheQuotaError, CacheServerError, CacheUnavailableError } from '@leyyo/cache';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import type * as IoredisSdk from '@leyyo/cache-ioredis/sdk';
import type { Redis, RedisOptions } from '@leyyo/cache-ioredis/sdk';
import {
  MAX_PRIORITY,
  QueueAuthenticationError,
  QueueBase,
  QueueSetup,
  QueueQuotaError,
  QueueTimeoutError,
  QueueTryFailedError,
  QueueUnavailableError,
  type EventLedger,
  type FailedJob,
  type JobInfo,
  type JobOutcome,
  type JobState,
  type QueueCache,
  type QueueErrorClass,
  type QueueSettings,
  type WireFlowJob,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import type * as Bullmq from 'bullmq';
import type {
  FlowJob,
  FlowProducer,
  JobNode,
  JobsOptions,
  Queue as BullQueue,
  Worker as BullWorker,
} from 'bullmq';
import { QueueBullmqConfig, type QueueBullmqOptions } from './config/bullmq.config.ts';

/**
 * Claims an event (`EventLedger.claim`): free, expired, or held by the same job (its retry); then
 * held by that job for `ARGV[2]` ms. A finished event holds `done`, never a job's value.
 */
const CLAIM_EVENT_SCRIPT = `local held = redis.call('GET', KEYS[1])
if held == false or held == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return 1
end
return 0`;

/**
 * The events of a BullMQ connection in Redis (outbox-65): a key per event next to BullMQ's keys of
 * its queue (`<prefix>:{<queue>}:leyyo-event:<event id>`, the same slot in a cluster), with a time
 * to live, so Redis forgets it by itself. A claim is a script (SET NX would not let the retry of the
 * same job claim again); a finish overwrites it with `done` for the window.
 */
class BullmqEventLedger implements EventLedger {
  constructor(
    private readonly _native: () => RedisClient,
    private readonly _keyPrefix: () => string,
  ) {}

  async claim(queue: string, eventId: string, jobId: string, holdMs: number): Promise<boolean> {
    const claimed = await this._native().eval(
      CLAIM_EVENT_SCRIPT,
      1,
      this._keyOf(queue, eventId),
      `run:${jobId}`,
      String(holdMs),
    );
    return claimed === 1;
  }

  async finish(queue: string, eventId: string, windowMs: number): Promise<void> {
    await this._native().set(this._keyOf(queue, eventId), 'done', 'PX', windowMs);
  }

  private _keyOf(queue: string, eventId: string): string {
    return `${this._keyPrefix()}:{${queue}}:leyyo-event:${eventId}`;
  }
}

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

/** How long BullMQ keeps a completed job by default, in seconds: a day. */
const COMPLETED_KEEP_SECONDS = 86_400;
/** The most completed jobs of a queue BullMQ keeps by default. */
const COMPLETED_KEEP_COUNT = 1000;
/** How long BullMQ keeps a failed job by default, in seconds: 7 days. */
const FAILED_KEEP_SECONDS = 604_800;
/** The most failed jobs of a queue BullMQ keeps by default. */
const FAILED_KEEP_COUNT = 10_000;

const log = logger.named('leyyo.queue.QueueBullmq');

/** The start of a Redis reply that refuses the credentials or a command of the user (ACL). */
const AUTH_REPLY = /^(NOAUTH|WRONGPASS|NOPERM)\b/;
/**
 * The start of a Redis reply for a limit of the server: no memory left under `maxmemory` (OOM), the
 * `maxclients` reached.
 */
const QUOTA_REPLY = /^(OOM\b|ERR max number of clients reached)/;
/** The message of ioredis when a command outlived `commandTimeout`. */
const TIMED_OUT = 'Command timed out';

/** How long before a debounced job is due its key is freed, at most, in milliseconds. */
const DEBOUNCE_MARGIN_MS = 100;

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
  /** The BullMQ queues by name (`maxQueues` of them); an evicted one is closed. */
  private readonly _queues: QueueCache<BullQueue> = this.queueCache('bullmq queues', (queue) =>
    queue.close(),
  );
  private readonly _running = new Set<Running>();
  private _flows: FlowProducer | undefined;
  /** The events its workers ran, in Redis (`eventLedger`). */
  private readonly _events: EventLedger = new BullmqEventLedger(
    () => this._ready().native,
    () => this.resolved().keyPrefix ?? 'bull',
  );
  /** The module of BullMQ, loaded on the first open (`_bullmq`). */
  private _module: typeof Bullmq | undefined;
  /** The module of ioredis, loaded on the first open (`_ioredis`): the worker connections need its `Redis`. */
  private _sdk: typeof IoredisSdk | undefined;

  /** BullMQ throttles keys from the first add (deduplication with a `ttl`). */
  override readonly hasKeyWindows: boolean = true;
  /** BullMQ debounces keys (deduplication with `extend` and `replace` on a delayed job). */
  override readonly hasDebounce: boolean = true;
  /** BullMQ limits the jobs a queue starts over every worker (its limiter). */
  override readonly hasRateLimit: boolean = true;
  override readonly hasFailedJobs: boolean = true;
  /** BullMQ runs a parent once its children completed (flows). */
  override readonly hasFlows: boolean = true;
  /** BullMQ removes a job that is not locked by a worker (`Queue.remove`). */
  override readonly hasCancel: boolean = true;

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
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._connection !== undefined) {
      return;
    }
    const { url, prefix, commandTimeoutMs, insecure } = this.resolved();
    // Loaded on the first open: an application whose connection never opens never loads BullMQ.
    this._module ??= await import('bullmq');
    this._sdk ??= await import('@leyyo/cache-ioredis/sdk');
    // QUEUE_BULLMQ_COMMAND_TIMEOUT_MS limits the commands of the queue's own connection; a worker's
    // blocking connection has none (`work`).
    const setup = CacheIoredis.create(this.name).configure({
      url,
      prefix,
      commandTimeoutMs,
      insecure,
    });
    const own = (this._library === undefined ? setup : setup.native(this._library)).$leyyo.build();
    const attached = cache.list().filter((c): c is CacheIoredis => c instanceof CacheIoredis);
    const shared = this.shareOf(own, attached);
    const connection = shared ?? own;
    if (connection.topology === 'proxy') {
      throw new DeveloperError(
        'leyyo.queue.bullmq.proxy',
        'BullMQ cannot run behind a Redis proxy',
        {
          connection: this.name,
          driver: this.tech,
          cache: connection.name,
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
    const isOwned = shared === undefined;
    const canceled = Promise.withResolvers<never>();
    const onAbort = (): void => {
      canceled.reject(
        new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
      );
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      // The open of a shared connection is its host's: only the wait for it ends.
      await Promise.race([connection.connect(isOwned ? signal : undefined), canceled.promise]);
      signal?.throwIfAborted();
    } catch (e) {
      if (signal?.aborted !== true) {
        // The connect of `@leyyo/cache-ioredis` fails with an error of the cache; the error of
        // ioredis below it is classified as one of the queue area.
        const isCache =
          e instanceof CacheUnavailableError ||
          e instanceof CacheServerError ||
          e instanceof CacheQuotaError;
        throw isCache ? (e.$causes[0] ?? e) : e;
      }
      if (isOwned) {
        void closing.quietly(() => connection.close(), { area: 'queue', connection: this.name });
      }
      throw new QueueUnavailableError({
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
    this._connection = connection;
    this._isOwned = isOwned;
  }

  protected async disconnect(): Promise<void> {
    const queues = this._queues.clear();
    const connection = this._connection;
    const isOwned = this._isOwned;
    const flows = this._flows;
    this._connection = undefined;
    this._isOwned = false;
    this._flows = undefined;
    await Promise.allSettled([...queues.map((q) => q.close()), flows?.close()]);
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

  protected override async enqueueFlow(
    jobs: readonly WireFlowJob[],
  ): Promise<Record<string, string>> {
    const connection = this._ready();
    if (connection.topology === 'cluster' && new Set(jobs.map((j) => j.queue)).size > 1) {
      throw new DeveloperError(
        'leyyo.queue.bullmq.flow-slots',
        'A flow on a Redis Cluster keeps its jobs in one queue',
        {
          connection: this.name,
          driver: this.tech,
          queues: [...new Set(jobs.map((j) => j.queue))],
          hint: 'BullMQ adds a flow in one script over the keys of its queues; each queue is in a slot of its own on a Redis Cluster, and a script cannot reach keys of several slots.',
          fix: 'Put the jobs of the flow in one queue (the handler tells them apart by their data), or run the queue on a single Redis or Sentinel.',
        },
      );
    }
    const byRef = new Map(jobs.map((j) => [j.ref, j]));
    const waited = new Set(jobs.flatMap((j) => j.dependsOn));
    const nodeOf = (job: WireFlowJob): FlowJob => ({
      name: job.queue,
      queueName: this._bullName(job.queue),
      data: { h: job.headers, v: job.value },
      opts: this._opts(job),
      ...this._prefix(),
      children: job.dependsOn.flatMap((r) => {
        const child = byRef.get(r);
        return child === undefined ? [] : [nodeOf(child)];
      }),
    });
    const roots = jobs.filter((j) => !waited.has(j.ref));
    if (this._flows === undefined) {
      const made = new this._bullmq.FlowProducer({
        ...this._prefix(),
        connection: connection.native,
      });
      this._flows = made;
      this._whenFailed(made, () => {
        if (this._flows === made) {
          this._flows = undefined;
        }
      });
    }
    const added = await this._flows.addBulk(roots.map((r) => nodeOf(r)));
    const ids: Record<string, string> = {};
    const collect = (job: WireFlowJob, node: JobNode): void => {
      ids[job.ref] = node.job.id ?? '';
      job.dependsOn.forEach((r, index) => {
        const child = byRef.get(r);
        const found = node.children?.[index];
        if (child !== undefined && found !== undefined) {
          collect(child, found);
        }
      });
    };
    roots.forEach((r, index) => {
      const node = added[index];
      if (node !== undefined) {
        collect(r, node);
      }
    });
    return ids;
  }

  protected override async findFailedJobs(
    queue: string,
    limit: number,
    offset: number,
  ): Promise<{ readonly items: readonly FailedJob[]; readonly total: number }> {
    const bull = this._queue(queue);
    const [jobs, total] = await Promise.all([
      bull.getFailed(offset, offset + limit - 1),
      bull.getFailedCount(),
    ]);
    return {
      items: jobs.map((j) => ({
        queue,
        id: j.id ?? '',
        attempts: j.attemptsMade,
        ...(j.failedReason === '' ? {} : { reason: j.failedReason }),
        ...(j.finishedOn === undefined ? {} : { failedAt: new Date(j.finishedOn).toISOString() }),
      })),
      total,
    };
  }

  protected override async retryFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    for (const job of await this._failedOf(queue, ids)) {
      await job.retry('failed', { resetAttemptsMade: true, resetAttemptsStarted: true });
    }
  }

  protected override async removeFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    for (const job of await this._failedOf(queue, ids)) {
      await job.remove();
    }
  }

  /**
   * Removes a job that waits (`waiting`, `prioritized`, `waiting-children`) or is delayed
   * (its `delayMs` or the wait before its next try). BullMQ's remove refuses a job locked by a
   * worker (`0`), so a job taken between the read of its state and the remove still runs. A job
   * of a flow is left, as on pg-boss: the job waiting for it would wait forever.
   */
  protected override async cancelJob(queue: string, id: string): Promise<boolean> {
    const bull = this._queue(queue);
    const job = await bull.getJob(id);
    if (job === undefined) {
      return false;
    }
    const state = STATES[await job.getState()];
    if ((state !== 'waiting' && state !== 'delayed') || job.parentKey !== undefined) {
      return false;
    }
    const children = await job.getDependenciesCount();
    if (Object.values(children).some((count) => count > 0)) {
      return false;
    }
    return (await bull.remove(id, { removeChildren: false })) === 1;
  }

  /** The failed jobs of the ids; another id is skipped. */
  private async _failedOf(
    queue: string,
    ids: readonly string[],
  ): Promise<NonNullable<Awaited<ReturnType<BullQueue['getJob']>>>[]> {
    const bull = this._queue(queue);
    const found = [];
    for (const id of ids) {
      const job = await bull.getJob(id);
      if (job !== undefined && (await job.isFailed())) {
        found.push(job);
      }
    }
    return found;
  }

  protected override errorClassOf(e: unknown): QueueErrorClass | undefined {
    const message = e instanceof Error ? e.message : '';
    return AUTH_REPLY.test(message)
      ? QueueAuthenticationError
      : QUOTA_REPLY.test(message)
        ? QueueQuotaError
        : message === TIMED_OUT
          ? QueueTimeoutError
          : undefined;
  }

  protected async readJob(queue: string, id: string): Promise<JobInfo | undefined> {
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

  /**
   * The worker's own connection to a single Redis: the options of `native` without its command and
   * socket timeouts (absent, since ioredis takes 0 as a timeout too). `duplicate()` would keep
   * them: it spreads the options of the connection it is made from.
   */
  private _blocking(native: Redis): Redis {
    const { replyMapping, ...options } = native.options;
    delete options.commandTimeout;
    delete options.socketTimeout;
    // `replyMapping` only when set: ioredis types its `options` looser than its constructor.
    return new this._ioredis.Redis({
      ...options,
      ...(replyMapping === undefined ? {} : { replyMapping }),
      maxRetriesPerRequest: null,
      enableOfflineQueue: true,
      // Never lazy, unlike the connection it copies: BullMQ opens a lazy connection itself, takes
      // the first failed try for its end and never reads a job on it, although ioredis connects
      // again. One that opens by itself is waited for until it is ready.
      lazyConnect: false,
    });
  }

  /**
   * The worker's own connection to a Redis Cluster: its node options (password, TLS) without the
   * command and socket timeouts. `duplicate()` merges the `redisOptions` given into those of the
   * cluster it copies (ioredis 6), so a timeout left out came back and every blocking read of the
   * worker (`BZPOPMIN`, up to the time of the next delayed job) failed after `commandTimeoutMs`
   * (queue-233); the timeouts are given as `undefined`, which the merge keeps.
   */
  private _blockingCluster(native: Exclude<RedisClient, Redis>): RedisClient {
    const { replyMapping, ...node } = native.options.redisOptions ?? {};
    // `undefined` on purpose: the merge keeps it, where a missing key would let the copied one back.
    const noTimeouts = { commandTimeout: undefined, socketTimeout: undefined } as unknown as Pick<
      RedisOptions,
      'commandTimeout' | 'socketTimeout'
    >;
    return native.duplicate(undefined, {
      enableOfflineQueue: true,
      // Never lazy, for the reason `_blocking` gives.
      lazyConnect: false,
      redisOptions: {
        ...node,
        ...noTimeouts,
        ...(replyMapping === undefined ? {} : { replyMapping }),
        maxRetriesPerRequest: null,
      },
    });
  }

  protected work(options: WireProcessOptions): Promise<WireProcessor> {
    const native = this._ready().native;
    // Read first: a value out of its range throws, and the connection below opens by itself.
    const settings = {
      ...this._prefix(),
      ...this._stalls(),
      // For the jobs added without them (by an older version, or another connection).
      ...this._keeps(),
    };
    // A worker blocks its connection, so it gets one of its own; BullMQ needs no retry limit. Its
    // blocking reads wait longer than any command timeout (BullMQ waits for jobs up to seconds),
    // so the copy drops the command and socket timeouts of the connection it is made from: with
    // them, every blocking read failed after `commandTimeoutMs` and a job added while the worker
    // waited was never taken.
    const client: RedisClient =
      native instanceof this._ioredis.Redis
        ? this._blocking(native)
        : this._blockingCluster(native);
    // The leases of the running jobs: BullMQ tells when it could not renew the lock of one (another
    // worker took it, or it is gone), and the base stops that job's handler (fencing). A renewal
    // that hangs (Redis unreachable for this worker only) tells nothing: `_watchLocks` fences a
    // job whose lock was not renewed in time.
    const leases = new Map<string, AbortController>();
    // A stop past its time gave the leases up (`force` below).
    const state = { isForced: false };
    const renewedAt = new Map<string, number>();
    const worker = this._orDisconnect(
      client,
      () =>
        new this._bullmq.Worker<{ h: Record<string, string>; v: string }>(
          this._bullName(options.queue),
          async (job) => {
            const id = job.id ?? '';
            const lease = new AbortController();
            leases.set(id, lease);
            renewedAt.set(id, Date.now());
            let outcome: JobOutcome;
            try {
              outcome = await options.onJob({
                id,
                value: job.data.v,
                headers: job.data.h,
                attempt: job.attemptsMade + 1,
                retries: (job.opts.attempts ?? 1) - 1,
                setProgress: (percent) => job.updateProgress(percent),
                leaseLost: lease.signal,
                isLeaseStopped: () => state.isForced,
              });
            } finally {
              leases.delete(id);
              renewedAt.delete(id);
            }
            if (outcome.isOk) {
              return;
            }
            if (outcome.overrun !== undefined) {
              // A timed-out try that still runs keeps its job (BullMQ renews its lock meanwhile) and
              // its slot of the concurrency: the job fails once the try ended (or the worker stops),
              // so it never runs twice at once. A job BullMQ moved itself would have its lock renewed
              // without end.
              await outcome.overrun;
            }
            // BullMQ keeps the message as the failed reason; only the FQN of the error's class is kept
            // (`failedReasonOf`), never the handler's message, which may hold the job's data (the stack
            // is never kept, _opts).
            if (outcome.isFinal) {
              throw new this._bullmq.UnrecoverableError(this.failedReasonOf(outcome.error));
            }
            throw new QueueTryFailedError({ reason: this.failedReasonOf(outcome.error) });
          },
          {
            ...settings,
            connection: client,
            concurrency: options.concurrency,
            ...(options.rateLimit === undefined
              ? {}
              : {
                  limiter: { max: options.rateLimit.max, duration: options.rateLimit.durationMs },
                }),
          },
        ),
    );
    worker.on('error', (e) => {
      log.warn('a bullmq worker failed', e, { queue: this.name, name: options.queue });
    });
    worker.on('lockRenewalFailed', (ids: string[]) => {
      for (const id of ids) {
        const lease = leases.get(id);
        if (lease !== undefined && !lease.signal.aborted) {
          log.warn('the lock of a bullmq job could not be renewed; its handler is stopped', {
            queue: this.name,
            name: options.queue,
            jobId: id,
          });
          lease.abort(
            new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'lock' }),
          );
        }
      }
    });
    worker.on('locksRenewed', ({ jobIds }) => {
      const now = Date.now();
      for (const id of jobIds) {
        if (renewedAt.has(id)) {
          renewedAt.set(id, now);
        }
      }
    });
    const stopWatch = this._watchLocks(worker.opts, leases, renewedAt, options.queue);
    const running: Running = { worker, client };
    this._running.add(running);
    // A connection of the worker that is lost connects again; one whose start fails for good (a
    // refused command, a Redis too old) leaves a worker that never reads a job.
    let hasFailed = false;
    worker.waitUntilReady().catch((e: unknown) => {
      hasFailed = true;
      if (this._running.has(running)) {
        log.error('a bullmq worker could not start; it takes no jobs', e, {
          queue: this.name,
          name: options.queue,
        });
      }
    });
    return Promise.resolve({
      isRunning: () => !hasFailed && worker.isRunning(),
      // Waiting and prioritized: the jobs no worker took yet, two list lengths in one call.
      waiting: async () => {
        const counts = await this._queue(options.queue).getJobCounts('waiting', 'prioritized');
        return (counts['waiting'] ?? 0) + (counts['prioritized'] ?? 0);
      },
      stop: async (signal) => {
        stopWatch();
        if (!this._running.delete(running)) {
          return;
        }
        const force = (): void => {
          state.isForced = true;
          for (const lease of leases.values()) {
            lease.abort(
              new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'stop' }),
            );
          }
          client.disconnect();
          const fields = { area: 'queue', tech: 'bullmq', connection: this.name };
          // Worker.close() reuses its first promise, even if a later call asks to force it.
          void closing.quietly(() => worker.backend.close(true), fields);
          void closing.quietly(() => worker.backend.disconnectBlocking(false), fields);
        };
        signal?.addEventListener('abort', force, { once: true });
        try {
          const forceImmediately = signal?.aborted === true;
          if (forceImmediately) {
            force();
          }
          await worker.close(forceImmediately);
        } finally {
          signal?.removeEventListener('abort', force);
          client.disconnect();
        }
      },
    });
  }

  /**
   * What `make` gives; when it throws, `client`, which nothing holds then, is disconnected, as it
   * would connect again for ever.
   */
  private _orDisconnect<T>(client: RedisClient, make: () => T): T {
    try {
      return make();
    } catch (e) {
      client.disconnect();
      throw e;
    }
  }

  /**
   * Fences the jobs whose lock was not renewed in time. BullMQ checks its locks every half of
   * `lockRenewTime` and renews one older than that, so a healthy lock is renewed at most
   * `lockDuration - lockRenewTime / 2` after the last renewal (22.5 s of 30 s by default). This
   * watch looks every quarter of `lockRenewTime` and fences a job not renewed within
   * `lockDuration` less one of its looks, after that worst case and before the lock expires.
   */
  private _watchLocks(
    opts: { readonly lockDuration?: number; readonly lockRenewTime?: number },
    leases: ReadonlyMap<string, AbortController>,
    renewedAt: ReadonlyMap<string, number>,
    name: string,
  ): StopWork {
    const lockMs = opts.lockDuration ?? 30_000;
    const lookMs = Math.max(250, (opts.lockRenewTime ?? lockMs / 2) / 4);
    // A loop of `backgroundWork` (never keeps the process alive); nothing to defer, a look is sync.
    return backgroundWork.every('leyyo.queue.bullmq.QueueBullmq.watchLocks', lookMs, () => {
      const now = Date.now();
      for (const [id, at] of renewedAt) {
        const lease = leases.get(id);
        if (lease === undefined || lease.signal.aborted || now - at < lockMs - lookMs) {
          continue;
        }
        log.warn('the lock of a bullmq job was not renewed in time; its handler is stopped', {
          queue: this.name,
          name,
          jobId: id,
        });
        lease.abort(
          new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'lock' }),
        );
      }
    });
  }

  /** The BullMQ options of a job: tries, waits and priority. */
  private _opts(job: WireJob): JobsOptions {
    return {
      attempts: job.retries + 1,
      // No stack of a failed try is kept in Redis; the reason is the FQN of the error's class only.
      stackTraceLimit: 0,
      ...this._keeps(),
      backoff: { type: job.isBackoff ? 'exponential' : 'fixed', delay: job.retryDelayMs },
      // BullMQ runs a lower number first and a job without one before every prioritized job, so
      // every job gets one: 1 for the highest Leyyo priority, MAX_PRIORITY + 1 for 0.
      priority: MAX_PRIORITY + 1 - job.priority,
      ...(job.delayMs === 0 ? {} : { delay: job.delayMs }),
      ...(job.key === undefined ? {} : this._deduplication(job.key, job)),
    };
  }

  /**
   * The deduplication of a keyed job. Simple deduplication holds the key until the job completes
   * or fails; a throttle for its ttl from the first add, whatever the job does. A debounce delays
   * the job by its wait and replaces the delayed job on every add (`replace`), with the key's ttl
   * started again (`extend`). The ttl ends a little before the job is due, so an add once the job
   * is due or running finds the key free and adds the next job; with a ttl to the end, an add in
   * the moment the job is taken would be dropped (`keepLastIfActive` would keep it, but holds the
   * key while the job waits for a worker, and drops the adds of that time).
   */
  private _deduplication(key: string, job: WireJob): JobsOptions {
    if (job.debounceMs !== undefined) {
      const margin = Math.min(DEBOUNCE_MARGIN_MS, Math.floor(job.debounceMs / 10));
      return {
        delay: job.debounceMs,
        deduplication: {
          id: key,
          ttl: Math.max(1, job.debounceMs - margin),
          extend: true,
          replace: true,
        },
      };
    }
    return {
      deduplication: job.throttleMs === undefined ? { id: key } : { id: key, ttl: job.throttleMs },
    };
  }

  /**
   * The BullMQ queue of a name, made once and closed with the connection, or when `maxQueues`
   * others were used since.
   */
  private _queue(name: string): BullQueue {
    let found = this._queues.get(name);
    if (found === undefined) {
      found = new this._bullmq.Queue(this._bullName(name), {
        ...this._prefix(),
        connection: this._ready().native,
      });
      found.on('error', (e) => {
        log.warn('a bullmq queue failed', e, { queue: this.name, name });
      });
      this._queues.set(name, found);
      const made = found;
      this._whenFailed(made, () => {
        if (this._queues.get(name) === made) {
          this._queues.delete(name);
        }
      });
    }
    return found;
  }

  /**
   * Forgets a queue or flow producer of BullMQ whose first commands failed (`forget`): BullMQ keeps
   * that failure for every later call, also when Redis is back, so the next call makes a new one.
   */
  private _whenFailed(made: Pick<BullQueue, 'waitUntilReady' | 'close'>, forget: () => void): void {
    made.waitUntilReady().catch(() => {
      forget();
      void closing.quietly(() => made.close(), { area: 'queue', connection: this.name });
    });
  }

  /**
   * The name BullMQ gets for a Leyyo queue: hash-tagged, `{orders.send}`, so every key of the queue
   * (`bull:{orders.send}:wait`, ...) is in one hash slot of a Redis Cluster, as its Lua scripts
   * need, and each queue in a slot of its own. On a single server the tag changes nothing. Only
   * BullMQ sees it; errors, logs, metrics, hooks and jobs keep the plain name. The base refuses a
   * name with braces (`leyyo.queue.invalid-queue`) before it gets here.
   */
  /**
   * The lock and the stalls of a worker (`lockDurationMs`, `maxStalledCount`).
   * @throws {DeveloperError} `leyyo.queue.invalid-options` for a value out of its range.
   */
  private _stalls(): { lockDuration?: number; maxStalledCount?: number } {
    const { lockDurationMs, maxStalledCount } = this.resolved();
    for (const [option, value, least] of [
      ['lockDurationMs', lockDurationMs, 1000],
      ['maxStalledCount', maxStalledCount, 0],
    ] as const) {
      if (value !== undefined && (!Number.isSafeInteger(value) || value < least)) {
        throw new DeveloperError(
          'leyyo.queue.invalid-options',
          `${option} is an integer of at least ${String(least)}`,
          {
            option,
            value,
            hint: 'lockDurationMs is how long the lock of a running job lasts (at least a second); maxStalledCount how often a job may stall before it fails.',
            fix: `Give ${option} a whole number of ${String(least)} or more, e.g. .configure({ ..., lockDurationMs: 30000, maxStalledCount: 1 }), or leave it out.`,
          },
        );
      }
    }
    return {
      ...(lockDurationMs === undefined ? {} : { lockDuration: lockDurationMs }),
      ...(maxStalledCount === undefined ? {} : { maxStalledCount }),
    };
  }

  /**
   * How long BullMQ keeps finished jobs in Redis (`completedKeep*`, `failedKeep*`): completed ones
   * a day and at most 1000, failed ones 7 days and at most 10000 per queue, so `listFailed` and
   * `retryFailed` find them for a week. Without them every job stays forever.
   * @throws {DeveloperError} `leyyo.queue.invalid-options` for a value out of its range.
   */
  private _keeps(): {
    removeOnComplete: { age: number; count: number };
    removeOnFail: { age: number; count: number };
  } {
    const own = this.resolved();
    const values = {
      completedKeepSeconds: own.completedKeepSeconds ?? COMPLETED_KEEP_SECONDS,
      completedKeepCount: own.completedKeepCount ?? COMPLETED_KEEP_COUNT,
      failedKeepSeconds: own.failedKeepSeconds ?? FAILED_KEEP_SECONDS,
      failedKeepCount: own.failedKeepCount ?? FAILED_KEEP_COUNT,
    };
    for (const [option, value] of Object.entries(values)) {
      if (!Number.isSafeInteger(value) || value < 1) {
        throw new DeveloperError('leyyo.queue.invalid-options', `${option} is a positive integer`, {
          option,
          value,
          hint: 'BullMQ keeps finished jobs in Redis for completedKeepSeconds / failedKeepSeconds and at most completedKeepCount / failedKeepCount of them per queue; without a limit Redis fills up.',
          fix: `Give ${option} a whole number of 1 or more, e.g. .configure({ ..., failedKeepSeconds: 604800, failedKeepCount: 10000 }), or leave it out for the default.`,
        });
      }
    }
    return {
      removeOnComplete: { age: values.completedKeepSeconds, count: values.completedKeepCount },
      removeOnFail: { age: values.failedKeepSeconds, count: values.failedKeepCount },
    };
  }

  /** The events its workers ran are kept in Redis, next to the jobs (`BullmqEventLedger`). */
  protected override eventLedger(): EventLedger {
    return this._events;
  }

  private _bullName(queue: string): string {
    return `{${queue}}`;
  }

  /** BullMQ's key prefix, when the options give one. */
  private _prefix(): { prefix?: string } {
    const { keyPrefix } = this.resolved();
    return keyPrefix === undefined ? {} : { prefix: keyPrefix };
  }

  private _ready(): CacheIoredis {
    return this.assertOpen(this._connection, 'BullMQ');
  }

  /**
   * The module of BullMQ, loaded by `open`.
   * @throws {DeveloperError} `leyyo.queue.not-open` before the first open.
   */
  private get _bullmq(): typeof Bullmq {
    return this.assertOpen(this._module, 'BullMQ');
  }

  /**
   * The module of ioredis (`@leyyo/cache-ioredis/sdk`), loaded by `open`.
   * @throws {DeveloperError} `leyyo.queue.not-open` before the first open.
   */
  private get _ioredis(): typeof IoredisSdk {
    return this.assertOpen(this._sdk, 'BullMQ');
  }
}
