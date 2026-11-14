import { Alias, Config, Field, Sealed } from '@leyyo/core';
import type { QueueOptions } from '@leyyo/queue';

/** The FQN of `QueueAwsConfig`, its token in `.configure(...)`. */
export const QUEUE_AWS_CONFIG = 'leyyo.queue.aws.QueueAwsConfig';

/**
 * The options of an SQS queue connection. Credentials come from the default chain of the AWS SDK
 * or from `.native({ credentials })`.
 */
export interface QueueAwsOptions extends QueueOptions {
  /** The AWS region; the SDK's own (the profile) when missing. */
  readonly region?: string | undefined;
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
 * (`.configure(QUEUE_AWS_CONFIG)`). The AWS SDK's own variables are aliases: `AWS_REGION`, and
 * `AWS_ENDPOINT_URL_SQS` or `AWS_ENDPOINT_URL`.
 */
@Config(QUEUE_AWS_CONFIG, { prefix: 'QUEUE_AWS', onDemand: true })
export class QueueAwsConfig implements QueueAwsOptions {
  /** `QUEUE_AWS_REGION`, or `AWS_REGION`. */
  @Field('text | undefined') @Alias('AWS_REGION') @Sealed() region: string | undefined;
  /** `QUEUE_AWS_ENDPOINT`, or `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL`. */
  @Field('text | undefined') @Alias('AWS_ENDPOINT_URL_SQS', 'AWS_ENDPOINT_URL') @Sealed() endpoint:
    string | undefined;
  /** `QUEUE_AWS_RETRIES`: tries of a failed job after the first; 3 when missing. */
  @Field('integer | undefined') retries: number | undefined;
  /** `QUEUE_AWS_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('integer | undefined') retryDelayMs: number | undefined;
  /** `QUEUE_AWS_IS_BACKOFF`: doubles the wait before each further try; off when missing. */
  @Field('boolean | undefined') isBackoff: boolean | undefined;
  /** `QUEUE_AWS_IS_BAGGAGE_TRUSTED`: workers read the `baggage` header; off when missing. */
  @Field('boolean | undefined') @Sealed() isBaggageTrusted: boolean | undefined;
}
