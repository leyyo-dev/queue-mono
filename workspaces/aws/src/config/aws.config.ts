import { Alias, Config, Field, Sealed } from '@leyyo/core';
import type { QueueOptions } from '@leyyo/queue';
import { awsCredentials, type AwsCredentialsOptions } from '@leyyo/cloud-aws';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `QueueAwsConfig`, its token in `.configure(...)`. */
export const QUEUE_AWS_CONFIG = FQN.of('QueueAwsConfig');

/**
 * The options of an SQS queue connection: the region and the credentials of `@leyyo/cloud-aws`
 * (keys, profile, role, web identity; the default chain of the AWS SDK without them), and those of
 * SQS. A credential provider of `.native({ credentials })` is used when the options name none.
 */
export interface QueueAwsOptions extends QueueOptions, AwsCredentialsOptions {
  /** Another endpoint, e.g. ElasticMQ or LocalStack. */
  readonly endpoint?: string | undefined;
  /**
   * The queues that are SQS FIFO queues (`<name>.fifo`): their jobs run in the order they were
   * added, one at a time per queue (with `concurrency` 1), each delivered once. A FIFO queue takes
   * no `delayMs`. Given in code only; a queue made standard stays standard in SQS.
   */
  readonly fifoQueues?: readonly string[] | undefined;
}

/**
 * The config of an SQS queue connection, `QUEUE_AWS_*`, read only when a connection uses it
 * (`.configure(QUEUE_AWS_CONFIG)`). The credential fields come from `@leyyo/cloud-aws`
 * (`QUEUE_AWS_REGION` or `AWS_REGION`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN`,
 * `_PROFILE`, `_ROLE_ARN`, `_ROLE_SESSION_NAME`, `_EXTERNAL_ID`, `_WEB_IDENTITY_TOKEN_FILE`). The
 * endpoint falls back to `AWS_ENDPOINT_URL_SQS` or `AWS_ENDPOINT_URL`.
 */
@Config(QUEUE_AWS_CONFIG, { prefix: 'QUEUE_AWS', onDemand: true })
export class QueueAwsConfig extends awsCredentials.fieldsOf(Object) implements QueueAwsOptions {
  /** `QUEUE_AWS_ENDPOINT`, or `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL`. */
  @Field('leyyo.core.PlainText | undefined')
  @Alias('AWS_ENDPOINT_URL_SQS', 'AWS_ENDPOINT_URL')
  @Sealed()
  endpoint: string | undefined;
  /** `QUEUE_AWS_RETRIES`: tries of a failed job after the first; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `QUEUE_AWS_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `QUEUE_AWS_IS_BACKOFF`: doubles the wait before each further try; off when missing. */
  @Field('boolean | undefined')
  isBackoff: boolean | undefined;
  /** `QUEUE_AWS_JOB_TIMEOUT_MS`: how long one try of a job may run; 900000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobTimeoutMs: number | undefined;
  /** `QUEUE_AWS_JOB_GRACE_MS`: how long a timed-out job is kept for its handler to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobGraceMs: number | undefined;
  /**
   * `QUEUE_AWS_EVENT_WINDOW_MS`: how long a worker remembers the event of a job it finished, and
   * drops a second job with that `event-id`; 86400000 (24 hours) when missing, 0 turns it off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `QUEUE_AWS_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `QUEUE_AWS_MAX_QUEUES`: the most queues the connection keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxQueues: number | undefined;
  /**
   * `QUEUE_AWS_IS_BAGGAGE_TRUSTED`: workers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  @Sealed()
  isBaggageTrusted: boolean | undefined;
  /**
   * `QUEUE_AWS_EAGER`: the connection opens at start also without workers; off when missing (it
   * opens on its first add). `QUEUE_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `QUEUE_AWS_LISTENERS`: `off` holds its workers back at start until `workers.start(...)`; on
   * when missing. `QUEUE_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
}
