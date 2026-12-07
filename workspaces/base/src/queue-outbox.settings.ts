import { Field, Settings } from '@leyyo/core';

/**
 * How the outbox relay of a queue connection moves its jobs to the queue (`QueueOutbox`);
 * changeable while it runs: `{ "leyyo.queue.QueueOutboxSettings": { "batchSize": 50 } }`. A value
 * given in `.outbox({ ... })` of the setup wins over them.
 * Part of the connection's own outbox table, deprecated since 2026-12-07 (queue-300); the outbox
 * of `@leyyo/outbox` has its own settings (`OutboxSettings`).
 */
@Settings('leyyo.queue.QueueOutboxSettings')
export class QueueOutboxSettings {
  /** Jobs per round; at least 1. */
  @Field('leyyo.core.Integer')
  batchSize = 100;
  /** The wait after a round that found less than a batch, in milliseconds. */
  @Field('leyyo.core.Integer')
  intervalMs = 1000;
  /**
   * The failures of one job before it is parked (`parked_at`, logged as an error); at least 1. An
   * unavailable queue (503) is no failure of the job.
   */
  @Field('leyyo.core.Integer')
  maxAttempts = 10;
  /**
   * The wait before a failed job is tried again, in milliseconds; it doubles with every failure, up
   * to 5 minutes.
   */
  @Field('leyyo.core.Integer')
  retryMs = 1000;
  /**
   * How long a relay holds a job it adds, in milliseconds: no other relay adds it meanwhile. A relay
   * that died holds its job until then; another relay adds it after.
   */
  @Field('leyyo.core.Integer')
  leaseMs = 60_000;
}
