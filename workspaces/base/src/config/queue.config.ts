import { Config, Field } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `QueueConfig`. */
export const QUEUE_CONFIG = FQN.of('QueueConfig');

/**
 * The settings of every queue connection of the process, `QUEUE_*`: operations force an open or
 * hold the workers back without code. Each wins over the same key of a connection's own config
 * (`QUEUE_BULLMQ_EAGER`, `QUEUE_BULLMQ_LISTENERS`) and over its `.configure(...)`.
 */
@Config(QUEUE_CONFIG, { prefix: 'QUEUE' })
export class QueueConfig {
  /**
   * `QUEUE_EAGER`: every connection opens at start, also one without workers; when unset each
   * connection's own `eager` decides (off by default: a connection without workers opens on its
   * first add).
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `QUEUE_LISTENERS`: `off` holds the workers of every connection back at start (web pods of an
   * image whose worker pods run the jobs); `workers.start(...)` starts them. When unset each
   * connection's own `listeners` decides (on by default).
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
