import { Config, Field, Sealed } from '@leyyo/core';
import { SqlPostgresConfig, type SqlPostgresOptions } from '@leyyo/sql-postgres';
import type { QueueOptions } from '@leyyo/queue';
import type { QueuePolicy } from 'pg-boss';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `QueuePgbossConfig`, its token in `.configure(...)`. */
export const QUEUE_PGBOSS_CONFIG = FQN.of('QueuePgbossConfig');

/**
 * The options of a pg-boss queue connection as its config carries them: those of the PostgreSQL
 * connection of `@leyyo/sql-postgres` it runs on, and pg-boss's own.
 */
export interface QueuePgbossConf extends SqlPostgresOptions, QueueOptions {
  /** The schema of pg-boss's tables; `pgboss` when missing. */
  readonly schema?: string | undefined;
  /** Seconds between two looks for new jobs, at least 0.5; 2 when missing. */
  readonly pollingIntervalSeconds?: number | undefined;
  /**
   * Whether a worker of this process is woken as soon as a job is added to its queue (LISTEN /
   * NOTIFY on one client of the pool) instead of at its next poll; `true` by default.
   */
  readonly isListening?: boolean | undefined;
  /**
   * Seconds within which a worker of pg-boss must beat for its running job (at least 10); a job
   * without a beat in time is taken as lost and tried again, sooner than its expiry. 30 by default;
   * `0` turns it off, and a lost job then waits for its expiry (`jobTimeoutMs` and `jobGraceMs` plus
   * a minute).
   */
  readonly heartbeatSeconds?: number | undefined;
}

/** The options of a pg-boss queue connection: those of the config and the queue policies. */
export interface QueuePgbossOptions extends QueuePgbossConf {
  /**
   * The pg-boss policy of a queue, by its Leyyo name; `standard` when left out. Jobs with a unique
   * `key` go only to an `exclusive` queue, where every job should carry a key: pg-boss lets one
   * unkeyed job wait or run there at a time.
   */
  readonly policies?: Readonly<Record<string, QueuePolicy>> | undefined;
}

/**
 * The config of a pg-boss queue connection, `QUEUE_PGBOSS_*`, read only when a connection uses it
 * (`.configure(QUEUE_PGBOSS_CONFIG)`). It is `SqlPostgresConfig` under its own prefix: a key that
 * is not set falls back to `SQL_POSTGRES_*` (after pg's own aliases), except the password, which is
 * a secret (`QUEUE_PGBOSS_PASSWORD` is set on its own). The policies are an object, so only the
 * options give them (`QueuePgbossConf`).
 */
@Config(QUEUE_PGBOSS_CONFIG, { prefix: 'QUEUE_PGBOSS', onDemand: true, fallback: 'SQL_POSTGRES' })
export class QueuePgbossConfig extends SqlPostgresConfig implements QueuePgbossConf {
  /** `QUEUE_PGBOSS_SCHEMA`: the schema of pg-boss's tables; `pgboss` when missing. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  schema: string | undefined;
  /** `QUEUE_PGBOSS_POLLING_INTERVAL_SECONDS`: seconds between two looks for jobs; 2 when missing. */
  @Field('number | undefined')
  pollingIntervalSeconds: number | undefined;
  @Field('boolean | undefined')
  isListening: boolean | undefined;
  /** `QUEUE_PGBOSS_RETRIES`: tries of a failed job after the first; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `QUEUE_PGBOSS_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `QUEUE_PGBOSS_IS_BACKOFF`: doubles the wait before each further try; off when missing. */
  @Field('boolean | undefined')
  isBackoff: boolean | undefined;
  /** `QUEUE_PGBOSS_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `QUEUE_PGBOSS_MAX_QUEUES`: the most queues the connection keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxQueues: number | undefined;
  /**
   * `QUEUE_PGBOSS_IS_BAGGAGE_TRUSTED`: workers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  @Sealed()
  isBaggageTrusted: boolean | undefined;
  /** `QUEUE_PGBOSS_JOB_TIMEOUT_MS`: how long one try of a job may run; 900000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobTimeoutMs: number | undefined;
  /** `QUEUE_PGBOSS_JOB_GRACE_MS`: how long a timed-out job is kept for its handler to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobGraceMs: number | undefined;
  /**
   * `QUEUE_PGBOSS_EVENT_WINDOW_MS`: how long a worker remembers the event of a job it finished, and
   * drops a second job with that `event-id`; 86400000 (24 hours) when missing, 0 turns it off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `QUEUE_PGBOSS_HEARTBEAT_SECONDS`: a running job's beat, at least 10; 30 when missing, off at 0. */
  @Field('leyyo.core.Integer | undefined')
  heartbeatSeconds: number | undefined;
  /**
   * `QUEUE_PGBOSS_EAGER`: the connection opens at start also without workers; off when missing (it
   * opens on its first add). `QUEUE_EAGER` wins over it. It takes the place of the `eager` of
   * `SqlPostgresConfig` with the queue's meaning.
   */
  @Field('boolean | undefined')
  override eager: boolean | undefined = undefined;
  /**
   * `QUEUE_PGBOSS_LISTENERS`: `off` holds its workers back at start until `workers.start(...)`; on
   * when missing. `QUEUE_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
