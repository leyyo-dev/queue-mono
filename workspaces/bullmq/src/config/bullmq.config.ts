import { Config, Field, Sealed } from '@leyyo/core';
import { CacheIoredisConfig, type CacheIoredisOptions } from '@leyyo/cache-ioredis';
import type { QueueOptions } from '@leyyo/queue';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `QueueBullmqConfig`, its token in `.configure(...)`. */
export const QUEUE_BULLMQ_CONFIG = FQN.of('QueueBullmqConfig');

/**
 * The options of a BullMQ queue connection: those of the ioredis connection of
 * `@leyyo/cache-ioredis` it runs on (`url`, `prefix`), and BullMQ's own.
 */
export interface QueueBullmqOptions extends CacheIoredisOptions, QueueOptions {
  /** The prefix of BullMQ's keys; `bull` when missing. */
  readonly keyPrefix?: string | undefined;
  /**
   * How long the lock of a running job lasts, in milliseconds (renewed at half of it while the
   * worker lives); 30000 when missing. A job whose lock ran out (its worker died or blocked the event
   * loop that long) is stalled and goes back to the queue.
   */
  readonly lockDurationMs?: number | undefined;
  /**
   * How often a job may stall and go back to the queue before it fails; 1 when missing. Each
   * stall runs the job again: delivery is at least once.
   */
  readonly maxStalledCount?: number | undefined;
  /** How long a completed job is kept in Redis, in seconds; 86400 (a day) when missing. */
  readonly completedKeepSeconds?: number | undefined;
  /** The most completed jobs of a queue kept in Redis; 1000 when missing. */
  readonly completedKeepCount?: number | undefined;
  /**
   * How long a failed job is kept in Redis, in seconds; 604800 (7 days) when missing. `listFailed`
   * and `retryFailed` find it only that long.
   */
  readonly failedKeepSeconds?: number | undefined;
  /** The most failed jobs of a queue kept in Redis; 10000 when missing. */
  readonly failedKeepCount?: number | undefined;
}

/**
 * The config of a BullMQ queue connection, `QUEUE_BULLMQ_*`, read only when a connection uses it
 * (`.configure(QUEUE_BULLMQ_CONFIG)`). It is `CacheIoredisConfig` under its own prefix: a key that
 * is not set falls back to `CACHE_IOREDIS_*`, except the URL, which is a secret
 * (`QUEUE_BULLMQ_URL` is set on its own).
 */
@Config(QUEUE_BULLMQ_CONFIG, { prefix: 'QUEUE_BULLMQ', onDemand: true, fallback: 'CACHE_IOREDIS' })
export class QueueBullmqConfig extends CacheIoredisConfig implements QueueBullmqOptions {
  /** `QUEUE_BULLMQ_KEY_PREFIX`: the prefix of BullMQ's keys; `bull` when missing. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  keyPrefix: string | undefined;
  /** `QUEUE_BULLMQ_RETRIES`: tries of a failed job after the first; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `QUEUE_BULLMQ_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `QUEUE_BULLMQ_IS_BACKOFF`: doubles the wait before each further try; off when missing. */
  @Field('boolean | undefined')
  isBackoff: boolean | undefined;
  /** `QUEUE_BULLMQ_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `QUEUE_BULLMQ_MAX_QUEUES`: the most queues the connection keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxQueues: number | undefined;
  /**
   * `QUEUE_BULLMQ_IS_BAGGAGE_TRUSTED`: workers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  @Sealed()
  isBaggageTrusted: boolean | undefined;
  /** `QUEUE_BULLMQ_JOB_TIMEOUT_MS`: how long one try of a job may run; 900000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobTimeoutMs: number | undefined;
  /** `QUEUE_BULLMQ_JOB_GRACE_MS`: how long a timed-out job is kept for its handler to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobGraceMs: number | undefined;
  /**
   * `QUEUE_BULLMQ_EVENT_WINDOW_MS`: how long a worker remembers the event of a job it finished, and
   * drops a second job with that `event-id`; 86400000 (24 hours) when missing, 0 turns it off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `QUEUE_BULLMQ_COMPLETED_KEEP_SECONDS`: how long a completed job stays in Redis; 86400 when missing. */
  @Field('leyyo.core.Integer | undefined')
  completedKeepSeconds: number | undefined;
  /** `QUEUE_BULLMQ_COMPLETED_KEEP_COUNT`: the most completed jobs of a queue in Redis; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  completedKeepCount: number | undefined;
  /** `QUEUE_BULLMQ_FAILED_KEEP_SECONDS`: how long a failed job stays in Redis; 604800 when missing. */
  @Field('leyyo.core.Integer | undefined')
  failedKeepSeconds: number | undefined;
  /** `QUEUE_BULLMQ_FAILED_KEEP_COUNT`: the most failed jobs of a queue in Redis; 10000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  failedKeepCount: number | undefined;
  /** `QUEUE_BULLMQ_LOCK_DURATION_MS`: the lock of a running job; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  lockDurationMs: number | undefined;
  /** `QUEUE_BULLMQ_MAX_STALLED_COUNT`: stalls of a job before it fails; 1 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxStalledCount: number | undefined;
  /**
   * `QUEUE_BULLMQ_EAGER`: the connection opens at start also without workers; off when missing (it
   * opens on its first add). `QUEUE_EAGER` wins over it. It takes the place of the `eager` of
   * `CacheIoredisConfig` with the queue's meaning.
   */
  @Field('boolean | undefined')
  override eager: boolean | undefined = undefined;
  /**
   * `QUEUE_BULLMQ_LISTENERS`: `off` holds its workers back at start until `workers.start(...)`; on
   * when missing. `QUEUE_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
