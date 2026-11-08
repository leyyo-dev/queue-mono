import { Config, Field } from '@leyyo/core';
import { CacheIoredisConfig, type CacheIoredisOptions } from '@leyyo/cache-ioredis';
import type { QueueOptions } from '@leyyo/queue';

/** The FQN of `QueueBullmqConfig`, its token in `.configure(...)`. */
export const QUEUE_BULLMQ_CONFIG = 'leyyo.queue.bullmq.QueueBullmqConfig';

/**
 * The options of a BullMQ queue connection: those of the ioredis connection of
 * `@leyyo/cache-ioredis` it runs on (`url`, `prefix`), and BullMQ's own.
 */
export interface QueueBullmqOptions extends CacheIoredisOptions, QueueOptions {
  /** The prefix of BullMQ's keys; `bull` when missing. */
  readonly keyPrefix?: string | undefined;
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
  @Field('text | undefined') keyPrefix: string | undefined;
  /** `QUEUE_BULLMQ_RETRIES`: tries of a failed job after the first; 3 when missing. */
  @Field('integer | undefined') retries: number | undefined;
  /** `QUEUE_BULLMQ_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('integer | undefined') retryDelayMs: number | undefined;
  /** `QUEUE_BULLMQ_IS_BACKOFF`: doubles the wait before each further try; off when missing. */
  @Field('boolean | undefined') isBackoff: boolean | undefined;
}
