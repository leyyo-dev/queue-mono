import {
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { QueueOptions } from '@leyyo/queue';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `QueueQstashConfig`, its token in `.configure(...)`. */
export const QUEUE_QSTASH_CONFIG = FQN.of('QueueQstashConfig');

/** The address of QStash's API when the options give none. */
export const QUEUE_QSTASH_BASE_URL = 'https://qstash.upstash.io';

/**
 * The options of an Upstash QStash queue connection: its token, its signing keys, and the public
 * address of the service that QStash delivers the jobs to.
 */
export interface QueueQstashOptions extends QueueOptions {
  /** The token of the QStash account (`QSTASH_TOKEN`), sent as `Authorization: Bearer`. */
  readonly token: string;
  /** The current signing key (`sig_...`), which checks the signature of every delivered job. */
  readonly currentSigningKey: string;
  /** The next signing key, also taken during a rotation of the keys. */
  readonly nextSigningKey?: string | undefined;
  /**
   * The public address of the service as QStash reaches it, its context path included
   * (`https://api.velo.example/orders-api`): jobs are delivered to
   * `{deliveryUrl}/leyyo/queue/qstash/{queue}`, the route the worker serves. `https://` (an
   * `http://` one on loopback only, or with `insecure`).
   */
  readonly deliveryUrl: string;
  /** The address of the API; `https://qstash.upstash.io` when missing (a region, the local server). */
  readonly baseUrl?: string | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660) for the deliveries:
   * off loopback `deliveryUrl` must be `https://` unless the connection has
   * `insecure: { reason }`, which lets `http://` through. The reason is required in `staging` and
   * `production`. The calls to `baseUrl` go through `HttpClient`, which reports them itself and
   * takes no exception from here.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of a QStash queue connection, `QUEUE_QSTASH_*`, read only when a connection uses it
 * (`.configure(QUEUE_QSTASH_CONFIG)`). The driver uses no SDK, so there are no aliases.
 */
@Config(QUEUE_QSTASH_CONFIG, { prefix: 'QUEUE_QSTASH', onDemand: true })
export class QueueQstashConfig implements QueueQstashOptions {
  /** `QUEUE_QSTASH_TOKEN`: the token of the account. */
  @Field('leyyo.core.PlainText')
  @Secret()
  @Sealed()
  token!: string;
  /** `QUEUE_QSTASH_CURRENT_SIGNING_KEY`: the current signing key. */
  @Field('leyyo.core.PlainText')
  @Secret()
  @Sealed()
  currentSigningKey!: string;
  /** `QUEUE_QSTASH_NEXT_SIGNING_KEY`: the next signing key. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  nextSigningKey: string | undefined;
  /** `QUEUE_QSTASH_DELIVERY_URL`: the public address of the service, its context path included. */
  @Field('leyyo.core.PlainText')
  @Sealed()
  deliveryUrl!: string;
  /** `QUEUE_QSTASH_BASE_URL`: the address of the API; `https://qstash.upstash.io` when missing. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  baseUrl: string | undefined;
  /** `QUEUE_QSTASH_RETRIES`: tries of a failed job after the first; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `QUEUE_QSTASH_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `QUEUE_QSTASH_IS_BACKOFF`: doubles the wait before each further try; off when missing. */
  @Field('boolean | undefined')
  isBackoff: boolean | undefined;
  /** `QUEUE_QSTASH_JOB_TIMEOUT_MS`: how long one try of a job may run; 900000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobTimeoutMs: number | undefined;
  /** `QUEUE_QSTASH_JOB_GRACE_MS`: how long a timed-out job is kept for its handler to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  jobGraceMs: number | undefined;
  /**
   * `QUEUE_QSTASH_EVENT_WINDOW_MS`: how long a worker remembers the event of a job it finished, and
   * drops a second job with that `event-id`; 86400000 (24 hours) when missing, 0 turns it off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `QUEUE_QSTASH_CALL_TIMEOUT_MS`: the longest one call of the connection may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `QUEUE_QSTASH_MAX_QUEUES`: the most queues the connection keeps markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxQueues: number | undefined;
  /**
   * `QUEUE_QSTASH_IS_BAGGAGE_TRUSTED`: workers read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  @Sealed()
  isBaggageTrusted: boolean | undefined;
  /**
   * `QUEUE_QSTASH_EAGER`: the connection opens at start also without workers; off when missing (it
   * opens on its first add). `QUEUE_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `QUEUE_QSTASH_LISTENERS`: `off` holds its workers back at start until `workers.start(...)`; on
   * when missing. `QUEUE_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `QUEUE_QSTASH_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
