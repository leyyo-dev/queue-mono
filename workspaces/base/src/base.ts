import { AsyncLocalStorage } from 'node:async_hooks';
import { isDeepStrictEqual } from 'node:util';
import {
  type AnyClass,
  asl,
  callDeadline,
  callHandler,
  callSignal,
  BaseError,
  config,
  type ConnectionDirection,
  connections,
  contractNames,
  correlation,
  DeveloperError,
  type ErrorParams,
  getFqn,
  HandlerTimeoutError,
  headerAliases,
  type HookSet,
  logger,
  messaging,
  messagingCommandTool,
  type MessagingEndpointInput,
  messagingHookTool,
  type MessagingPolicy,
  messagingPolicyTool,
  type MessagingReaderCommand,
  type MessagingTarget,
  GatewayTimeoutError,
  propagation,
  ServiceUnavailableError,
  sourceHookTool,
  sourceSettings,
  type SourceSettings,
  timeLimits,
  TooManyRequestsError,
  tracing,
  ValidationError,
} from '@leyyo/core';
import { retryTool } from '@leyyo/util-retry';
import { QueueAuthenticationError } from './errors/queue-authentication.error.ts';
import { QueueQuotaError } from './errors/queue-quota.error.ts';
import { QueueTimeoutError } from './errors/queue-timeout.error.ts';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { QueueWorkerStoppedError } from './errors/queue-worker-stopped.error.ts';
import { QueueConfig } from './config/queue.config.ts';
import type { QueueConnectionScope } from './queue-connection-scope.ts';
import { queueHooks, type QueueHook } from './hooks.ts';
import { DeliveryModeItems, type DeliveryMode } from './delivery-mode.ts';
import type { JobState } from './job-state.ts';
import type { WorkerStatus } from './worker-status.ts';
import { QueueJobExpiredError } from './errors/queue-job-expired.error.ts';
import { QueueJobInvalidError } from './errors/queue-job-invalid.error.ts';
import { queueMetrics, type JobResult } from './metrics.ts';
import { QueueCacheImpl, type QueueCache } from './queue-cache.ts';
import { queueRelay } from './relay.ts';
import {
  OUTBOX_DEFAULT_NAME,
  OUTBOX_EVENT_ID_HEADER,
  outboxes,
  type OutboxTransaction,
} from '@leyyo/outbox';
import { createMemoryEventLedger, type EventLedger } from './event-ledger.ts';
import { FQN } from './leyyo/namespace.ts';

/**
 * The transaction a job is added in (`add(queue, input, { tx })`): a transaction of the store of
 * the outbox it goes into, such as the `tx` of `transaction(async (tx) => ...)` of `@leyyo/sql`.
 */
export type QueueTransaction = OutboxTransaction;

/** The error classes a driver maps an error of its library to (`QueueBase.errorClassOf`). */
export type QueueErrorClass =
  | typeof QueueUnavailableError
  | typeof QueueAuthenticationError
  | typeof QueueQuotaError
  | typeof QueueTimeoutError;

/**
 * The options every queue driver's options extend: how failed jobs are tried again, how long a
 * call may take and how many queues the connection keeps clients and markers for.
 */
export interface QueueOptions {
  /** How many times a failed job is tried again before it fails for good; 3 by default. */
  readonly retries?: number | undefined;
  /** The wait before the first new try, in milliseconds; 1000 by default. */
  readonly retryDelayMs?: number | undefined;
  /** Doubles the wait before each further try; off by default (the wait stays the same). */
  readonly isBackoff?: boolean | undefined;
  /**
   * How long one try of a job may run, in milliseconds; 900000 (15 minutes) by default, from 1000
   * to 86400000. When it passes, the try's `job.signal` is aborted with `HandlerTimeoutError` of
   * `@leyyo/core`, and the worker keeps the job (its lock, its visibility) up to `jobGraceMs` for
   * the handler to end; only then the try fails and the job is tried again like any failure. A
   * handler still running then keeps its slot of the worker's `concurrency` and its job (the job
   * fails once it ended or the worker stops), and is logged as an error; only pg-boss gives such a
   * job to another worker, once it outlives the expiry (a minute after the grace). A
   * promise cannot be cancelled: a handler must honour its signal. A driver that takes a job as
   * lost after a while (pg-boss's expiry) waits a minute longer than the timeout and the grace, so
   * it never gives a running try to another worker. Delivery is at least once: a job whose worker
   * died is run again, so a handler must be safe to run twice.
   */
  readonly jobTimeoutMs?: number | undefined;
  /**
   * How long a worker keeps a timed-out job for its handler to end after its signal was aborted,
   * in milliseconds (0 to 3600000); 5 % of `jobTimeoutMs` by default, at least 1000 (the same rule
   * in every messaging area of Leyyo).
   */
  readonly jobGraceMs?: number | undefined;
  /**
   * The longest one call of the connection may take, in milliseconds (0 to 3600000): connecting,
   * adding jobs, a flow, reading a job, starting a worker, the calls on failed jobs, a progress, a
   * health check (`dsr.10.3`). 120000 by default: a ceiling that only ends a call that would wait
   * forever, never a slow one; `0` turns it off. A call past it fails with `QueueTimeoutError`
   * (504), which never marks the connection down; a worker that started after its call timed out
   * is stopped. The library's own timeouts (`.native(...)`) still apply within it.
   */
  readonly callTimeoutMs?: number | undefined;
  /**
   * The most queues the connection keeps something for (1 to 1000000): the markers of the queues
   * it added jobs to, and per driver a client or a lookup of a queue (a BullMQ queue, an SQS URL,
   * a pg-boss queue it created). 1000 by default; past it the least recently used is dropped (its
   * client closed) with a warning, and made again on its next use (`prd.6.1`).
   */
  readonly maxQueues?: number | undefined;
  /**
   * How long a worker remembers the event of a job it finished, in milliseconds (0 to
   * 2592000000, 30 days); 86400000 (24 hours) by default, `0` turns it off (outbox-65). A job whose
   * `event-id` header (written by the outbox's relay) names an event a job of its queue finished
   * within it, or one another job of the queue runs now, is dropped: answered as done without
   * running its handler. A job without the header is never dropped. The events are kept on the
   * server where the driver can (BullMQ a Redis key, pg-boss a table), else in the memory of the
   * process (`QueueBase.eventLedger`).
   */
  readonly eventWindowMs?: number | undefined;
  /**
   * Whether a worker takes the context fields of a job's W3C `baggage` header (the fields marked
   * `propagate`, `propagation` of `@leyyo/core`). The connection's own setting wins; without one
   * `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default), so whoever can add a
   * job cannot set them. Turn it on only for a queue inside the platform, where every producer is a service
   * of it. The connection writes the header when it adds a job either way.
   */
  readonly isBaggageTrusted?: boolean | undefined;
  /**
   * Whether the connection opens at start also without workers. Off by default (on for the memory
   * driver): a connection with a worker opens at start, one without opens on its first add (or
   * other call), so its library is loaded and its connection made only then, and a wrong secret
   * shows there. Its config is still read and checked at start. `QUEUE_EAGER` wins over it.
   */
  readonly eager?: boolean | undefined;
  /**
   * Whether its workers start at start; on by default. Off, they are held back (logged once,
   * waiting in the health check) until `workers.start(...)`: one image runs web pods that only add
   * jobs and worker pods that run them. `QUEUE_LISTENERS` wins over it.
   */
  readonly listeners?: boolean | undefined;
  /**
   * How long the client of the connection lives: `process` (default), one client for the process;
   * `request`, one client per request, only on a driver that runs per request
   * (`connectionScopes`), else a developer error (`leyyo.queue.unsupported-scope`). Given in code
   * only: no driver config reads it, as it follows the runtime, not the deployment.
   */
  readonly connectionScope?: QueueConnectionScope | undefined;
}

/** A connection of another repo's driver that a queue driver builds on (`dsr.5`). */
export interface QueueRoot {
  readonly name: string;
  readonly $leyyo: { options(): object; readonly library: unknown };
}

/** The name of a queue connection created without one. */
export const QUEUE_DEFAULT_NAME = 'main';

/**
 * Where a connection takes its settings from, given by its setup: the options themselves, or the
 * config section to read them from at bootstrap (`SourceSettings` of `@leyyo/core`).
 */
export type QueueSettings<O extends object, C extends object> = SourceSettings<O, C>;

/**
 * What only the packages of leyyo use of a connection (`nam.1.6`).
 * @internal
 */
export interface QueueBaseLeyyo<O> {
  /** The options of the connection, read from its config on the first call (after the load). */
  options(): O;
  /** What `.native(...)` gave the driver; `undefined` without it. */
  readonly library: unknown;
  /**
   * Whether the connection opens at start also without workers: `QUEUE_EAGER`, else its own
   * `eager`. Reads its options (after the config load).
   * @throws {DeveloperError} `leyyo.queue.eager-request` for `QUEUE_EAGER=true` on a connection
   * of the request scope.
   */
  isEager(): boolean;
  /**
   * Whether its workers start at start: `QUEUE_LISTENERS`, else its own `listeners`. Reads its
   * options (after the config load).
   */
  isListening(): boolean;
  /**
   * Gives the connection the hooks of its own (`.hook(...)` of its setup); its setup calls it
   * before it opens.
   */
  setHooks(own: HookSet<QueueHook>): void;
  /**
   * The endpoints the connection has now, as they were given to the hooks: those of its living
   * workers and the writers it declared (`declare`); none while it is closed. The pool gives them to
   * `messagingHookTool.registerSource`, for a hook attached after they were declared.
   */
  endpoints(): MessagingEndpointInput[];
  /**
   * Names the outbox of `@leyyo/outbox` the jobs added with `tx` go into (`.outbox(name)` of its
   * setup); its setup calls it before it opens.
   */
  setOutbox(name: string): void;
  /** Pauses the workers the command of the hub names (`docs/hooks.md` 7.4 of leyyo/common-mono). */
  pauseReaders(command: MessagingReaderCommand): Promise<void>;
  /** Resumes the workers the command names that no other pause holds. */
  resumeReaders(command: MessagingReaderCommand): Promise<void>;
}

/** The in-process worker of `mode: 'push'`: it runs the jobs handed to `deliver`. */
interface QueuePush extends WireProcessor {
  deliver(jobs: readonly WireReceived[]): Promise<JobOutcome[]>;
}

/** The jobs a worker's handler runs now: the calls they make run inside one. */
interface QueueTurns {
  /** The queue of the worker. */
  readonly queue: string;
  readonly active: Set<QueueTurn>;
  /**
   * Set once the worker stops (`Processor.stop`, `close`): a job the driver still hands it is
   * aborted with it at once.
   */
  halted?: QueueWorkerStoppedError | undefined;
}

/** The signals of one job of a worker: its worker stops (`stopping`), its handler must stop (`halt`). */
interface QueueTurnSignals {
  /** Aborted when the worker stops, also on a pause: an overrun no longer holds its slot. */
  readonly stopping: AbortSignal;
  /** Aborted when the worker stops for good (`Processor.stop`, `close`), never on a pause. */
  readonly halt: AbortSignal;
}

/** One job of a worker being run. */
interface QueueTurn {
  readonly owner: QueueTurns;
  /** Aborted when the worker stops, so its handler stops too (`_queueHalt`). */
  readonly halt: AbortController;
}

/** A worker the hub may pause: its endpoint and how it starts again. */
interface QueueReader {
  readonly endpoint: MessagingEndpointInput;
  /** The jobs its handler runs now. */
  readonly turns: QueueTurns;
  readonly start: () => Promise<WireProcessor>;
  processor: WireProcessor | undefined;
  isPaused: boolean;
  /** Whether a start of its worker is under way. */
  isStarting: boolean;
  /** Ends the tries in the background after a resume that failed (`_queueRetryResume`). */
  resuming?: AbortController | undefined;
}

/** A job to add. */
export interface AddInput<D = unknown> {
  /** The payload; sent as JSON. */
  readonly data: D;
  /** The version of the payload's shape; 1 by default. Queue names never carry a version. */
  readonly dataVersion?: number;
  /** Own headers; the names of `RESERVED_HEADERS` are written by the connection. */
  readonly headers?: Readonly<Record<string, string>>;
  /** A worker takes the job no sooner than this many milliseconds from now. */
  readonly delayMs?: number;
  /**
   * The time after which the job is not run anymore, a `Date` or epoch milliseconds; none by
   * default. It travels in the job's `Deadline` header (`callDeadline.toMessage` of `@leyyo/core`,
   * ISO 8601 in UTC). A worker that takes the job later, for its first try or a later one, does
   * not run it: the job fails for good with `QueueJobExpiredError`. A job taken in time runs with
   * the time left as the deadline of its call (`callDeadline.remainingMs`, `callDeadline.signal`),
   * so the calls it makes send it on. Given per job, never taken from the deadline of the call that
   * adds it: a job added by a request is meant to outlive it.
   * @see ISO 8601
   */
  readonly deadline?: Date | number;
  /**
   * From 0 (the default) to `MAX_PRIORITY`; waiting jobs of a higher priority are taken first,
   * jobs of the same priority in the order they were added.
   */
  readonly priority?: number;
  /** Tries again after a failure; the connection's `retries` by default. */
  readonly retries?: number;
  /** The wait before the first new try; the connection's `retryDelayMs` by default. */
  readonly retryDelayMs?: number;
  /** Doubles the wait before each further try; the connection's `isBackoff` by default. */
  readonly isBackoff?: boolean;
  /**
   * A unique key within the queue: while a job with the same key is not finished (waiting,
   * delayed, active or waiting for its next try), nothing is added and the id of that job is
   * answered. Once it completes or fails, the key can be added again.
   */
  readonly key?: string;
  /**
   * With `key`, a throttle instead: once a job with the key is added, adds of the key within this
   * many milliseconds add nothing and answer the id of that job, also after it finished. pg-boss
   * counts the window in clock slots of whole seconds (a slot starts at a multiple of its length),
   * so a second job may come sooner there. Needs `hasKeyWindows`.
   */
  readonly throttleMs?: number;
  /**
   * With `key`, a debounce: adds of the key within this many milliseconds collect into one job,
   * which runs once, this long after the last add, with the data of the last add. Each add
   * replaces the data of the waiting job and starts its wait again, and answers the id of the job
   * that waits now (BullMQ moves it to a new id on every add, pg-boss keeps it). An add while the
   * job runs starts a new debounced job, so a change made during a run is never lost. There is no
   * longest wait: adds that never stop keep the job waiting. Not together with `throttleMs` or
   * `delayMs`. Needs `hasDebounce`.
   */
  readonly debounceMs?: number;
  /**
   * The group of the job (a tenant, a customer): a worker with `groupConcurrency` runs at most that
   * many jobs of one group at a time. Needs `hasGroups`.
   */
  readonly group?: string;
}

/** How `add` and `addMany` add their jobs. */
export interface AddOptions {
  /**
   * The caller's transaction: the jobs are written into an outbox of `@leyyo/outbox` in this
   * transaction (`main`, or the one `.outbox('name')` of the setup names), so they are committed or
   * rolled back with the caller's records, and its relay adds them to the queue once the queue is
   * reachable. Without it the jobs go to the queue at once, as before.
   */
  readonly tx?: QueueTransaction;
}

/** A job of a flow (`addFlow`): a job that may wait for other jobs of the flow. */
export interface FlowJobInput<D = unknown> extends Omit<
  AddInput<D>,
  'key' | 'throttleMs' | 'debounceMs'
> {
  /** The queue of the job, by name or by its policy. */
  readonly queue: MessagingTarget;
  /** The name of the job in the flow, unique in it; `dependsOn` and the answer use it. */
  readonly ref: string;
  /**
   * The refs of the jobs that must complete before this one runs. A job is waited for by one job
   * at most (a flow is a tree); when it fails for good, the job waiting for it never runs.
   */
  readonly dependsOn?: readonly string[];
}

/** What `listFailed` reads: a page of the failed jobs, the latest first. */
export interface FailedJobQuery {
  /** How many jobs at most, 1 to 100; 20 by default, corrected into the range. */
  readonly limit?: number;
  /** How many jobs to skip; 0 by default, never below. */
  readonly offset?: number;
}

/** A job that failed for good. */
export interface FailedJob {
  readonly queue: string;
  readonly id: string;
  /** The tries made. */
  readonly attempts: number;
  /**
   * The FQN of the error class of its last try (`leyyo.queue.QueueTimeoutError`), as the answers
   * name it, or the class name of an error class without one; when the system keeps it. Never its
   * message or stack, which may hold the job's data.
   */
  readonly reason?: string;
  /**
   * When it failed, an ISO 8601 time in UTC, when the system keeps it.
   * @see ISO 8601
   */
  readonly failedAt?: string;
}

/** A page of failed jobs, in the shape of the leyyo lists (`pag`). */
export interface FailedJobPage {
  readonly items: readonly FailedJob[];
  readonly pagination: { readonly limit: number; readonly offset: number; readonly total: number };
}

/** A job a worker runs. */
export interface Job<D = unknown> {
  /** The queue it was added to. */
  readonly queue: string;
  /** The id the queue system gave it when it was added. */
  readonly id: string;
  readonly data: D;
  readonly dataVersion: number;
  readonly headers: Readonly<Record<string, string>>;
  /** The try that runs now, 1 for the first. */
  readonly attempt: number;
  /**
   * Aborted, with `HandlerTimeoutError`, when the try runs longer than `jobTimeoutMs`, and with
   * `QueueWorkerStoppedError` when its worker stops (`Processor.stop`, `close`; not a pause). Pass
   * it to the calls the handler makes (`fetch`, drivers) or check it between steps, and stop when
   * it is aborted; a handler that ignores it keeps running and holds its slot. A stop waits for a
   * told handler at most `jobGraceMs`; one that ended by then answers as it ended, one still
   * running fails its try, which is tried again while tries are left.
   */
  readonly signal: AbortSignal;
  /**
   * Reports how far the job is, from 0 to 100; read back with `findJob`.
   * @throws {DeveloperError} `leyyo.queue.no-progress` on a driver without progress.
   */
  progress(percent: number): Promise<void>;
}

/** What `findJob` knows about a job. */
export interface JobInfo {
  readonly queue: string;
  readonly id: string;
  readonly state: JobState;
  /** The tries made so far. */
  readonly attempts: number;
  /** The last progress reported, on a driver with progress. */
  readonly progress?: number;
}

/** A worker of a queue: the queue and what it does with each job. */
export interface ProcessOptions<D = unknown> {
  /**
   * The queue, by name or by its policy (`MessagingPolicy` of `@leyyo/core`); a service outside
   * a policy's readers is refused.
   */
  readonly queue: MessagingTarget;
  /**
   * Runs for each job in an `event` context of its own, with the correlation id of the call that
   * added it. A rejection is a failed try: the job is tried again until its `retries` are used up,
   * except for an error that trying again does not change, which fails it at once: a
   * `ValidationError` and an error of a client status (4xx) other than 408, 409, 423, 425 and
   * 429 (`EmailRejectedError`, `RecordNotFoundError`, `ForbiddenError`).
   */
  readonly handler: (job: Job<D>) => Promise<void>;
  /** How many jobs this process runs at once; 1 by default. */
  readonly concurrency?: number;
  /**
   * At most this many jobs of one `group` run at a time, over every worker of the queue. Needs
   * `hasGroups`.
   */
  readonly groupConcurrency?: number;
  /**
   * At most `max` jobs start in `durationMs`, over every worker of the queue. Needs
   * `hasRateLimit`.
   */
  readonly rateLimit?: { readonly max: number; readonly durationMs: number };
  /** Why the worker is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
  /**
   * How its jobs reach it: `pull` (the default) starts a worker of the driver, which takes them
   * from the queue; `push` starts none, and the jobs come through `Processor.deliver(...)` from
   * the platform that holds them, which settles each by the outcome it gets back. A pushed worker
   * takes no `groupConcurrency` and no `rateLimit`: the platform sets those.
   */
  readonly mode?: DeliveryMode;
}

/** A running worker. */
export interface Processor {
  readonly queue: string;
  /**
   * Takes no more jobs, aborts the signals of the running ones (`QueueWorkerStoppedError`), then
   * waits for them, each at most its `jobGraceMs`. Called from its own handler it does not wait
   * (that would wait for the handler itself) and leaves that handler's signal alone: the worker
   * stops once the handler ends, and a failure of that stop is logged.
   */
  stop(): Promise<void>;
  /**
   * Runs jobs the platform pushed (a worker of `mode: 'push'`): each through the handler as a
   * pulled job runs, at most `concurrency` at once, the others waiting for a slot. Answers the
   * outcome of each, in the order of `jobs`, for the platform to settle the job: done
   * (`isOk`), tried again by the platform while its tries are left, or failed for good
   * (`isFinal`). A try that timed out is answered once its handler ended (`overrun` is settled),
   * so the platform never hands the job to another worker while it still runs here. A worker
   * stopped, paused or closed answers every job as a failed try with `QueueWorkerStoppedError`,
   * so the platform delivers it again later. Never rejects for a job; the platform keeps the
   * retries, so nothing is tried again in the process.
   * @throws {DeveloperError} `leyyo.queue.not-push` on a worker of `mode: 'pull'`,
   * `leyyo.queue.invalid-options` for jobs that are not `WireReceived`s.
   */
  deliver(jobs: readonly WireReceived[]): Promise<JobOutcome[]>;
}

/** A job as the driver adds it. */
export interface WireJob {
  readonly value: string;
  readonly headers: Readonly<Record<string, string>>;
  /** Milliseconds from now; 0 when not delayed. */
  readonly delayMs: number;
  /** From 0 to `MAX_PRIORITY`; higher first. */
  readonly priority: number;
  readonly retries: number;
  readonly retryDelayMs: number;
  readonly isBackoff: boolean;
  /** The unique key, when one is given. */
  readonly key?: string;
  /** The throttle of the key, in milliseconds, when one is given. */
  readonly throttleMs?: number;
  /** The debounce of the key, in milliseconds, when one is given; the job waits this long. */
  readonly debounceMs?: number;
  /** The group, when one is given. */
  readonly group?: string;
}

/** A job of a flow as the driver adds it. */
export interface WireFlowJob extends WireJob {
  readonly queue: string;
  readonly ref: string;
  /** The refs it waits for; every ref is in one `dependsOn` at most. */
  readonly dependsOn: readonly string[];
}

/**
 * A job as the driver takes it from the queue, or as a platform pushes it
 * (`workers.deliver(...)`). A stable public contract: a host of a platform (an edge queue
 * consumer, a function triggered by a queue) builds it from the platform's message, so a change
 * to it is a breaking change.
 */
export interface WireReceived {
  readonly id: string;
  readonly value: string;
  readonly headers: Readonly<Record<string, string>>;
  /** The try that runs now, 1 for the first. */
  readonly attempt: number;
  /** How many times the job is tried again after its first try (its `retries`). */
  readonly retries: number;
  /** Stores the progress; left out by a driver without progress. */
  readonly setProgress?: (percent: number) => Promise<void>;
  /**
   * Writes the call fields only the driver has into the context of the job; the base runs it in
   * that context, after `messaging`.
   */
  readonly writeCallFields?: () => void;
  /**
   * Aborted by the driver when it lost the job's lease: its lock, visibility or claim could not be
   * kept, so the server gives the job to another worker. The base then aborts the handler's signal
   * with the reason (fencing), stops waiting for it like at its timeout, and fails the try; left
   * out by a driver that cannot tell.
   */
  readonly leaseLost?: AbortSignal;
  /**
   * Whether `leaseLost` aborted because the worker itself stops (a stop past its time), not because
   * the job is another worker's: the handler is told all the same, but its outgoing calls are not
   * cut (`callSignal` of `@leyyo/core`). Left out by a driver whose stop leaves the lease alone.
   */
  readonly isLeaseStopped?: () => boolean;
}

/** What ends a try before its handler does. */
interface QueueTryEnds {
  readonly lease: AbortSignal | undefined;
  /** Whether the lease aborted because the worker stops (`WireReceived.isLeaseStopped`). */
  readonly isLeaseStopped: () => boolean;
  readonly halt: AbortSignal;
}

/**
 * How a job ended: done, a failed try (tried again while tries are left), or a failure that no
 * try will fix (`isFinal`), which the driver fails at once. A stable public contract: a host of a
 * platform maps it to the platform's own answer (an ack, a retry, a dead letter), so a change to
 * it is a breaking change.
 */
export type JobOutcome =
  | { readonly isOk: true }
  | {
      readonly isOk: false;
      readonly error: unknown;
      readonly isFinal: boolean;
      /**
       * Set when the try timed out and its handler did not end within `jobGraceMs`: it still runs.
       * Settles (never rejects) when it ends or the worker stops. The driver waits for it before
       * it settles the job, keeping the job held (its lock, its visibility) and the slot of the
       * worker's `concurrency` taken until then, so the job never runs twice at once and the
       * process never runs more jobs than its concurrency.
       */
      readonly overrun?: Promise<void>;
    };

/** What the driver needs to run a worker. */
export interface WireProcessOptions {
  readonly queue: string;
  readonly concurrency: number;
  /** At most this many jobs of one group at a time, when given. */
  readonly groupConcurrency?: number;
  /** At most `max` jobs start in `durationMs`, when given. */
  readonly rateLimit?: { readonly max: number; readonly durationMs: number };
  /** Runs one job; never rejects. */
  readonly onJob: (job: WireReceived) => Promise<JobOutcome>;
}

/** A worker of the driver. */
export interface WireProcessor {
  /** Takes no more jobs and waits for active jobs. Abort requests immediate transport cleanup. */
  stop(signal?: AbortSignal): Promise<void>;
  /**
   * Whether the worker still takes jobs: `false` once it ended by itself (its loop failed and does
   * not start again). Read at every health check, so it reads state only. Left out by a driver
   * whose workers start again on their own.
   */
  isRunning?(): boolean;
  /**
   * The jobs of its queue waiting to be taken, read in one cheap question of the server (BullMQ:
   * the length of the waiting lists), at every health check. Left out by a driver that cannot
   * tell it cheaply.
   */
  waiting?(signal: AbortSignal): Promise<number>;
}

/** How a worker of the pod is doing: an entry of `QueueBase.workers()`. */
export interface QueueWorkerState {
  readonly queue: string;
  readonly status: WorkerStatus;
  /** The jobs its handlers run now. */
  readonly handling: number;
  /**
   * The jobs of its queue waiting to be taken, for a running worker of a driver that reads it
   * cheaply; missing when it could not be read.
   */
  readonly waiting?: number;
}

/** How long one try of a job may run by default: 15 minutes, pg-boss's own expiry. */
const DEFAULT_JOB_TIMEOUT_MS = 900_000;
const MIN_JOB_TIMEOUT_MS = 1000;
const MAX_JOB_TIMEOUT_MS = 86_400_000;
/** The longest grace of a timed-out job (`jobGraceMs`). */
const MAX_JOB_GRACE_MS = 3_600_000;
/** The longest a call of the connection takes without `callTimeoutMs`. */
const CALL_TIMEOUT_MS = 120_000;
/** The highest `callTimeoutMs`. */
const MAX_CALL_TIMEOUT_MS = 3_600_000;
/** The most declared queues a connection keeps for a late hook, as the endpoint memory of core. */
const MAX_DECLARED = 10_000;
/** The most queues a connection keeps something for without `maxQueues`. */
const MAX_QUEUES = 1000;
/** The highest `maxQueues`. */
const MAX_MAX_QUEUES = 1_000_000;
/** How long a finished event is remembered without `eventWindowMs`: 24 hours. */
const DEFAULT_EVENT_WINDOW_MS = 86_400_000;
/** The highest `eventWindowMs`: 30 days. */
const MAX_EVENT_WINDOW_MS = 2_592_000_000;

/** The scopes of a driver that opens one client for the process. */
const PROCESS_SCOPE: readonly QueueConnectionScope[] = Object.freeze(['process']);

/** The features a driver may lack, each refused with a developer error of its own key. */
type QueueFeature =
  'flows' | 'failed-jobs' | 'groups' | 'rate-limit' | 'key-windows' | 'debounce' | 'cancel';

/** What `bounded` races a call with. */
const LATE = Symbol('late');

/** The highest priority of a job. */
export const MAX_PRIORITY = 1000;

/** The longest unique key of a job. */
export const MAX_KEY_LENGTH = 255;

/** The most jobs of one flow. */
export const MAX_FLOW_JOBS = 100;

const MAX_FAILED_PAGE = 100;
const DEFAULT_FAILED_PAGE = 20;
const MAX_FAILED_IDS = 1000;

/** Headers the connection writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  correlation.eventHeader,
  'data-version',
  'content-type',
  callDeadline.messageHeader.toLowerCase(),
]);

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const SEGMENT = '[a-z0-9]+(-[a-z0-9]+)*';
const QUEUE = new RegExp(`^${SEGMENT}(\\.${SEGMENT})+$`);

/** The client statuses whose errors may pass on a later try (queue-276). */
const RETRYABLE_CLIENT_STATUSES: readonly number[] = [408, 409, 423, 425, 429];

const log = logger.named(FQN.of('QueueBase'));

/** The waits of `retryDelayOf`: 1 s doubled up to 30 s, spread by ±20 %. */
const RECONNECT_RETRY = { times: 0, delayMs: 1000, maxDelayMs: 30_000, jitter: 0.2 } as const;

/**
 * Settles once `running` settles or `signal` is aborted; at once when it is aborted already. Its
 * listener leaves the signal when `running` ends first: the signal of a worker lives as long as the
 * worker, and every overrun would leave one more behind (`prd.6.1`).
 */
const untilEndedOrAborted = (running: Promise<void>, signal: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const onAbort = (): void => {
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
    const ended = (): void => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    };
    running.then(ended, ended);
  });

/**
 * The values of options as plain data, to compare them: no class, no `undefined` field and no
 * empty object, so options given in code and a config with the same values are equal.
 */
const plain = (value: unknown): unknown => {
  if (Array.isArray(value)) {
    return value.map(plain);
  }
  if (typeof value !== 'object' || value === null) {
    return value;
  }
  const out: Record<string, unknown> = {};
  for (const [key, field] of Object.entries(value)) {
    const inner = plain(field);
    const isEmpty = typeof inner === 'object' && inner !== null && Object.keys(inner).length === 0;
    if (inner !== undefined && !isEmpty) {
      out[key] = inner;
    }
  }
  return out;
};

/**
 * A named connection to a job queue system: every job added is taken by one worker, tried again
 * when it fails and kept as `failed` after its last try. Drivers extend it and implement the
 * protected methods; the base checks names and options, writes the headers and runs every job in
 * a context of its own.
 */
export abstract class QueueBase<
  N = unknown,
  O extends QueueOptions = QueueOptions,
  C extends object = O,
> {
  /**
   * The setup of the connection `main`, configured: `{Driver}.configure({ ... })`. The steps after
   * it (`.native(...)`, `.hook(...)`) chain; `.attach()` is optional: it builds the connection there
   * and returns it, else the connection is built when the application starts.
   */
  static configure<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    value: Parameters<S['configure']>[0],
  ): S {
    return this.create().configure(value);
  }

  /** The setup of a connection with a name, configured next: `{Driver}.named('reports').configure({ ... })`. */
  static named<S extends { configure(value: never): S }>(
    this: { create(name?: string): S },
    name: string,
  ): Pick<S, 'configure'> {
    const setup = this.create(name);
    return { configure: (value) => setup.configure(value) };
  }

  /**
   * What the driver does with its server: `mixed` for a queue (it adds jobs and runs them). A
   * driver that only adds jobs says `outbound`; a worker mounted on it is a developer error at
   * start. Read by `QueueHost` to decide when the connection opens (`connections.start` of
   * `@leyyo/core`).
   */
  static direction: ConnectionDirection = 'mixed';

  /**
   * Whether a connection of the driver opens at start when neither its own `eager` (option or
   * key) nor the area's `_EAGER` key says: off, so it opens on its first use. A memory driver
   * says `true`: it loads no library and opens nothing real, so its `native` reads right after
   * the start; `eager: false` still makes it open on its first use.
   */
  static defaultEager = false;

  /** The name of the connection, unique among the queue connections of the process. */
  readonly name: string;
  /** The driver, e.g. `bullmq`. */
  readonly tech: string;
  /** Whether a job can report its progress; `job.progress` throws on a driver without it. */
  readonly hasProgress: boolean = true;
  /** Whether waiting jobs are taken by their `priority`; a priority above 0 is refused without it. */
  readonly hasPriority: boolean = true;
  /** Whether the system can tell where a job is; `findJob` throws on a driver without it. */
  readonly hasJobState: boolean = true;
  /** Whether jobs may carry a unique `key`; a key is refused without it. */
  readonly hasUniqueKey: boolean = true;
  /** Whether a key may hold a throttle (`throttleMs`); `false` by default. */
  readonly hasKeyWindows: boolean = false;
  /** Whether a key may hold a debounce (`debounceMs`); `false` by default. */
  readonly hasDebounce: boolean = false;
  /** Whether jobs may carry a `group` and workers a `groupConcurrency`; `false` by default. */
  readonly hasGroups: boolean = false;
  /** Whether workers may have a `rateLimit`; `false` by default. */
  readonly hasRateLimit: boolean = false;
  /** Whether the failed jobs can be listed, tried again and removed; `false` by default. */
  readonly hasFailedJobs: boolean = false;
  /** Whether jobs may wait for other jobs (`addFlow`); `false` by default. */
  readonly hasFlows: boolean = false;
  /**
   * Whether a waiting or delayed job can be taken out of its queue by its id (`cancel`); `false`
   * by default.
   */
  readonly hasCancel: boolean = false;
  /**
   * The longest `delayMs` (and `debounceMs`) the system keeps, in milliseconds: SQS 900000 (15
   * minutes); `undefined` when it has no limit. A longer wait is refused when the job is added,
   * never shortened: a long wait, a time of day or a job tied to records belongs to
   * `@leyyo/delayed` (leyyo/delayed-mono).
   */
  readonly maxDelayMs: number | undefined = undefined;
  private readonly _queueSettings: QueueSettings<O, C>;
  private readonly _queueLibrary: unknown;
  private _queueResolved: O | undefined;
  private _queueLeyyo: QueueBaseLeyyo<O> | undefined;
  private readonly _queueProcessors = new Set<WireProcessor>();
  /** The in-process workers of `mode: 'push'`, by the processor the reader holds. */
  private readonly _queuePushes = new WeakMap<WireProcessor, QueuePush>();
  /** The jobs each running worker's handler runs now. */
  private readonly _queueTurnsOf = new WeakMap<WireProcessor, QueueTurns>();
  /** The job whose handler makes a call: a worker stopped from its own handler never waits for itself. */
  private readonly _queueTurns = new AsyncLocalStorage<QueueTurn>();
  private readonly _queueReaders = new Set<QueueReader>();
  private _queueOpenedAt: number | undefined;
  /** Set by `close`, cleared by the next open: a closed connection gives no endpoint. */
  private _queueIsClosed = false;
  private _queueSharedWith: { readonly area: string; readonly name: string } | undefined;
  private _queueOwnHooks: HookSet<QueueHook> | undefined;
  /** The outbox of `@leyyo/outbox` that jobs added with `tx` go into (`.outbox('name')`). */
  private _queueOutboxName: string = OUTBOX_DEFAULT_NAME;
  /** The events of the connection in memory, made at the first job with an `event-id` (`eventLedger`). */
  private _queueMemoryLedger: EventLedger | undefined;
  /** The producer sides of the queues the connection added jobs to (`_queueWriterOf`). */
  private readonly _queueWriters: QueueCache<() => void>;
  /**
   * The queues `declare` named, with their policies, for a hook attached later; apart from the
   * markers, so writing to many other queues never drops one. At most `MAX_DECLARED`.
   */
  private readonly _queueDeclared = new Map<string, MessagingPolicy | undefined>();
  /** Grows with every close: an open that ends after a close closes the connection again. */
  private _queueEpoch = 0;
  /** The open under way, shared by the callers of `connect` meanwhile. */
  private _queueOpening: Promise<void> | undefined;
  private _queueOpenAbort: AbortController | undefined;

  /**
   * Takes the driver, the name, where the settings come from and what `.native(...)` gave. Options
   * given in code are checked here; a config when it is read.
   * @throws {DeveloperError} `leyyo.queue.invalid-name`, `leyyo.queue.invalid-options`,
   * `leyyo.queue.unsupported-scope`.
   */
  protected constructor(
    tech: string,
    name: string | undefined,
    settings: QueueSettings<O, C>,
    library?: unknown,
  ) {
    const given = name ?? QUEUE_DEFAULT_NAME;
    if (!NAME.test(given)) {
      throw new DeveloperError(
        'leyyo.queue.invalid-name',
        'A queue connection name is kebab-case',
        {
          name: given,
          hint: 'A connection name is its pool key, its health check (queue-<name>) and a metric label; kebab-case keeps them one form.',
          fix: `Give the setup a kebab-case name: ${new.target.name}.named('mails').configure(...), or ${new.target.name}.configure(...) for main.`,
        },
      );
    }
    this.tech = tech;
    this.name = given;
    this._queueWriters = this.queueCache('writers');
    this._queueSettings = settings;
    this._queueLibrary = library;
    if ('options' in settings) {
      this._queueCheckOptions(settings.options);
      this._queueCheckScope(settings.options);
    }
  }

  /**
   * The view of the connection for the packages of leyyo.
   * @internal
   */
  get $leyyo(): QueueBaseLeyyo<O> {
    this._queueLeyyo ??= {
      options: () => this.resolved(),
      isEager: () => this._queueIsEager(),
      isListening: () =>
        this._queueAreaSettings()?.listeners ?? this.resolved().listeners !== false,
      library: this._queueLibrary,
      setHooks: (own) => {
        this._queueOwnHooks = own;
      },
      endpoints: () => this._queueEndpoints(),
      setOutbox: (name) => {
        this._queueOutboxName = name;
      },
      pauseReaders: (command) => this._queuePauseReaders(command),
      resumeReaders: (command) => this._queueResumeReaders(command),
    };
    return this._queueLeyyo;
  }

  /**
   * The options, resolved once: those given in code, or the values of the config, read after the
   * config is loaded. Drivers read them when they connect.
   * @throws {ConfigLoadError}, {DeveloperError} `leyyo.core.config.wrong-config`,
   * `leyyo.queue.invalid-options`, `leyyo.queue.unsupported-scope`.
   */
  protected resolved(): O {
    if (this._queueResolved === undefined) {
      const read = sourceSettings.read(this._queueSettings, { area: 'queue', name: this.name });
      const options = 'options' in read ? read.options : this.toOptions(read.config);
      this._queueCheckOptions(options);
      if (!('options' in read)) {
        // Options in code were checked at attach; a driver may turn the config's values.
        this._queueCheckScope(options);
      }
      this._queueResolved = options;
    }
    return this._queueResolved;
  }

  /**
   * The options of a config: the config itself by default, since the config class implements the
   * options interface (`C` = `O`). A driver whose config differs (`dsr.3.5`) turns it here.
   */
  protected toOptions(values: C): O {
    return values as unknown as O;
  }

  /**
   * Refuses a `connectionScope` the driver does not run, and `eager: true` (option or driver key)
   * with `request`.
   * @throws {DeveloperError} `leyyo.queue.unsupported-scope`, `leyyo.queue.eager-request`.
   */
  private _queueCheckScope(options: O): void {
    const scope = this._queueScopeOf(options);
    if (this.connectionScopes.includes(scope)) {
      if (scope === 'request' && options.eager === true) {
        this._queueRefuseEagerRequest('eager');
      }
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.queue.unsupported-scope',
      `${driver} (${this.name}) does not run with the connection scope ${scope}`,
      {
        connection: this.name,
        driver: this.tech,
        scope,
        scopes: [...this.connectionScopes],
        hint: 'A client per request is for runtimes that forbid reusing a socket across requests (Cloudflare Workers); the drivers of Node.js open one client for the process.',
        fix: `Leave connectionScope out of the options of ${driver} (process), or use a driver that runs per request.`,
      },
    );
  }

  /**
   * Refuses opening a request-scoped connection at start: it has no request to belong to.
   * @throws {DeveloperError} `leyyo.queue.eager-request`.
   */
  private _queueRefuseEagerRequest(source: 'eager' | 'QUEUE_EAGER'): never {
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.queue.eager-request',
      `${driver} (${this.name}) opens a client per request, so it cannot open at start`,
      {
        connection: this.name,
        driver: this.tech,
        source,
        hint: 'A connection of the request scope opens a client for each request and closes it with the request; at start there is no request, so eager has nothing to open.',
        fix:
          source === 'eager'
            ? `Leave eager out of the options and the config of ${driver} (${this.name}), or leave connectionScope out (process).`
            : `Leave QUEUE_EAGER out where ${this.name} runs per request, or leave connectionScope out of its options (process).`,
      },
    );
  }

  /**
   * Whether the connection opens at start: `QUEUE_EAGER`, else its own `eager`, else the driver's
   * default; never with the request scope, whose client opens per request.
   * @throws {DeveloperError} `leyyo.queue.eager-request` for `QUEUE_EAGER=true` on a connection of the
   * request scope.
   */
  private _queueIsEager(): boolean {
    const area = this._queueAreaSettings()?.eager;
    const options = this.resolved();
    if (this._queueScopeOf(options) === 'request') {
      // A client per request never opens at start, whatever the driver's default says.
      if (area === true) {
        this._queueRefuseEagerRequest('QUEUE_EAGER');
      }
      return false;
    }
    return (
      area ??
      (options.eager ?? (this.constructor as { defaultEager?: boolean }).defaultEager) === true
    );
  }

  /**
   * Refuses a worker in `pull` mode on a connection of the request scope, as the worker pool does:
   * it is held open for longer than the one request its client lives for.
   * @throws {DeveloperError} `leyyo.queue.request-inbound`.
   */
  private _queueCheckInboundScope(): void {
    if (this.connectionScope !== 'request') {
      return;
    }
    const driver = this.constructor.name;
    throw new DeveloperError(
      'leyyo.queue.request-inbound',
      `${driver} (${this.name}) opens a client per request, so process cannot pull on it`,
      {
        connection: this.name,
        driver: this.tech,
        call: 'process',
        hint: 'A worker that pulls holds its client open until it stops; a connection of the request scope closes its client with each request, so the worker would close with it.',
        fix: `Process on a connection of the process scope (leave connectionScope out of ${this.name}), or give the worker mode: 'push' and hand its jobs in with Processor.deliver(...).`,
      },
    );
  }

  /** The `connectionScope` of the options; `process` without it. */
  private _queueScopeOf(options: O): QueueConnectionScope {
    return options.connectionScope ?? 'process';
  }

  /**
   * The attached connection of the root driver a driver built on it shares (`dsr.5.5`): of the same
   * class as `own` (the connection the driver would open), without `.native(...)`, and with the
   * same connection parameters, compared after the config is resolved; when a connection opens
   * (`eager`) is no parameter, so a root that opens at start is shared too, and `connectionScope`
   * `process` is the default it names. `undefined` when none matches; the driver then opens `own`.
   * @throws {DeveloperError} `leyyo.queue.ambiguous-share` when several match.
   */
  protected shareOf<R extends QueueRoot>(own: R, attached: readonly R[]): R | undefined {
    const wanted = this._queueParametersOf(own);
    const matches = attached.filter(
      (r) =>
        r.constructor === own.constructor &&
        r.$leyyo.library === undefined &&
        own.$leyyo.library === undefined &&
        isDeepStrictEqual(this._queueParametersOf(r), wanted),
    );
    if (matches.length > 1) {
      throw new DeveloperError(
        'leyyo.queue.ambiguous-share',
        'Several connections have the parameters of this queue connection',
        {
          connection: this.name,
          driver: this.tech,
          connections: matches.map((r) => r.name),
          hint: 'A queue connection shares the one attached connection with its parameters; with several it cannot tell which to take.',
          fix: 'Attach one connection with these parameters (give the others other parameters or .native(...)), or give this queue setup .native(...) so it opens its own.',
        },
      );
    }
    const shared = matches[0];
    if (shared !== undefined) {
      log.info('a queue connection shares a connection', {
        queue: this.name,
        driver: this.tech,
        connection: shared.name,
      });
    }
    return shared;
  }

  /** What the driver does with its server: the `static direction` of its class. */
  get direction(): ConnectionDirection {
    return (this.constructor as { direction?: ConnectionDirection }).direction ?? 'mixed';
  }

  /**
   * The connection parameters of a root connection, compared by `shareOf`: its options without
   * `eager`, which says when it opens, not to what (found by timeseries-mono, 2026-11-27), and
   * with `connectionScope` `process` taken as the default it is, so a root that names it still
   * matches one that leaves it out (sql-22).
   */
  private _queueParametersOf(root: QueueRoot): unknown {
    const parameters: Record<string, unknown> = { ...root.$leyyo.options() };
    delete parameters['eager'];
    if (parameters['connectionScope'] === 'process') {
      delete parameters['connectionScope'];
    }
    return plain(parameters);
  }

  /**
   * The client of the driver's library, for what Leyyo does not offer. With `connectionScope`
   * `process` it is one object for the process; with `request` it may be the client of the
   * current request only: read it where it is used, never keep it in a field or across requests
   * (Workers refuse a socket of another request).
   * @throws {DeveloperError} `leyyo.queue.not-open` before the connection is open.
   */
  abstract get native(): N;

  /**
   * How long the client of the connection lives: `process` (default), one client opened once and
   * shared by every call until shutdown, so `native` is the same object for every call; `request`,
   * one client per request (an edge driver), so `native` belongs to the request that reads it and
   * is never kept beyond it. Read from the options, so after the config is loaded for a config
   * source.
   */
  get connectionScope(): QueueConnectionScope {
    return this._queueScopeOf(this.resolved());
  }

  /**
   * The connection scopes the driver runs: `process` only; a driver that opens a client per
   * request adds `request`. Asked while the connection is built, so a getter, never a field.
   */
  protected get connectionScopes(): readonly QueueConnectionScope[] {
    return PROCESS_SCOPE;
  }

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Opens the connection: `QueueHost` calls it at bootstrap for a connection with workers or an
   * eager one, else its first call (an add) does, after the config is loaded. Concurrent calls
   * share one open. Once it is open, the hooks are told (`opened`, with the connection it shares), without waiting for
   * them: the connection's own (`.hook(...)` of its setup) when it has any, else those of
   * `queues.hook(...)` and of every data source.
   * @param signal ends the open before its time (the deadline of a shared first open in
   * `connections` of `@leyyo/core`): the call fails at once and the driver's open is aborted, so
   * the next call opens again instead of waiting for one that hangs.
   * @throws {QueueUnavailableError}, {QueueAuthenticationError}, {QueueTimeoutError} for an error of
   * the driver's library, its cause, as the driver maps it (`errorClassOf`).
   * @throws {BaseError} an error of leyyo as it is (`ConfigLoadError`, `DeveloperError`, ...).
   */
  async connect(signal?: AbortSignal): Promise<void> {
    const aborted = Promise.withResolvers<never>();
    const onAbort = (): void => {
      const error = new QueueUnavailableError({
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
      this._queueOpenAbort?.abort(error);
      aborted.reject(error);
    };
    if (signal?.aborted === true) {
      // Nothing is opened, and an open of another caller goes on.
      throw new QueueUnavailableError({
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
    }
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      await Promise.race([this._queueConnect(), aborted.promise]);
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
  }

  /** Opens the driver within `callTimeoutMs`, or joins the open on its way. */
  private async _queueConnect(): Promise<void> {
    const epoch = this._queueEpoch;
    let joined: AbortController | undefined;
    const opening = this.bounded('connect', () => {
      if (epoch !== this._queueEpoch || this._queueOpenAbort?.signal.aborted) {
        throw new QueueUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      if (this._queueOpening === undefined) {
        const controller = new AbortController();
        this._queueOpenAbort = controller;
        this._queueOpening = this._queueOpen(epoch, controller.signal).finally(() => {
          this._queueOpening = undefined;
          this._queueOpenAbort = undefined;
        });
      }
      joined = this._queueOpenAbort;
      return this._queueOpening;
    });
    try {
      await opening;
    } catch (e) {
      // Out of time while the driver still opens: its open ends too, so the next call opens again
      // instead of joining one that may hang for good. A driver that opens all the same is open.
      if (joined !== undefined && joined === this._queueOpenAbort) {
        joined.abort(e);
      }
      throw e;
    }
  }

  /**
   * Opens the driver, then tells the hooks once. A connection closed meanwhile (`epoch`) is closed
   * again: a late open must not leave a connection behind.
   */
  private async _queueOpen(epoch: number, signal: AbortSignal): Promise<void> {
    try {
      await this.open(signal);
    } catch (e) {
      // An aborted open ends with the reason of its abort, as the caller gave it.
      if (signal.aborted && e === signal.reason) {
        throw e;
      }
      // Also an error of another area's connection the driver opens (the database of pg-boss) names
      // this queue connection, with the other one as its cause.
      throw this.mapError(e, 'connect');
    }
    if (epoch !== this._queueEpoch) {
      await this.disconnect();
      throw new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' });
    }
    if (this._queueOpenedAt !== undefined) {
      return;
    }
    this._queueOpenedAt = Date.now();
    this._queueIsClosed = false;
    const sharedWith = this._queueSharedWith;
    sourceHookTool.opened(queueHooks, {
      area: 'queue',
      tech: this.tech,
      name: this.name,
      driver: this,
      settings: this._queueSettings,
      options: this.resolved(),
      library: this._queueLibrary,
      ...(sharedWith === undefined ? {} : { sharedWith }),
      own: this._queueOwnHooks,
    });
  }

  /**
   * Stops the workers, aborts the signals of their running jobs (`QueueWorkerStoppedError`) and
   * waits for them, each at most its `jobGraceMs`, then closes the connection. The same hooks as
   * at `connect` are told (`closed`), without waiting for them. Called from a job's handler, it
   * does not wait for that handler's own worker (that would wait for itself). The driver's close
   * of the connection is given up after `callTimeoutMs` (`0`: no limit), with a warning.
   *
   * With `timeoutMs` (the budget of a shutdown) the workers and the driver's close each get half
   * of it (the driver's close never more than `callTimeoutMs`): a worker still stopping past its
   * half has the signal of its stop aborted and is left behind with a warning.
   * @param timeoutMs the budget of the whole close; none for a close that waits for the jobs.
   */
  async close(timeoutMs?: number): Promise<void> {
    const phaseMs = timeoutMs === undefined ? undefined : Math.max(1, Math.floor(timeoutMs / 2));
    const callMs =
      this._queueResolved === undefined
        ? 0
        : (this._queueResolved.callTimeoutMs ?? CALL_TIMEOUT_MS);
    // The driver's close: `callTimeoutMs` (`0` and a connection never opened: no limit) and the phase.
    const disconnectMs =
      callMs > 0 && (phaseMs === undefined || callMs <= phaseMs) ? callMs : phaseMs;
    this._queueEpoch++;
    this._queueOpenAbort?.abort(
      new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
    );
    const running = [...this._queueProcessors];
    this._queueProcessors.clear();
    this._queueReaders.forEach((r) => r.resuming?.abort());
    this._queueReaders.clear();
    // A closed connection has no endpoint to read again, until it opens again.
    this._queueIsClosed = true;
    const isFromHandler = running.some((p) => this._queueIsOwnTurn(p));
    // From a handler, its own worker's stop waits for that handler: it is not waited for.
    const workerDeadline = new AbortController();
    await this._waitForClosePhase(
      Promise.allSettled(running.map((p) => this._queueStopWire(p, workerDeadline.signal))),
      phaseMs,
      'workers',
      workerDeadline,
    );
    const disconnectDeadline = new AbortController();
    const closing = this._waitForClosePhase(
      Promise.resolve().then(() => this.disconnect(disconnectDeadline.signal)),
      disconnectMs,
      'disconnect',
      disconnectDeadline,
      disconnectMs !== undefined && disconnectMs === callMs,
    ).finally(() => {
      // The connection counts as closed even when the driver failed to close it.
      const openedAt = this._queueOpenedAt;
      this._queueOpenedAt = undefined;
      this._queueSharedWith = undefined;
      if (openedAt !== undefined) {
        sourceHookTool.closed(queueHooks, {
          area: 'queue',
          tech: this.tech,
          name: this.name,
          openedAt,
          own: this._queueOwnHooks,
        });
      }
    });
    if (isFromHandler) {
      // A library whose stop waits for its running jobs (pg-boss) would wait for this handler: the
      // close is begun, not waited for; the driver forgets its client at once, and a failure of the
      // close is logged.
      closing.catch((e: unknown) => {
        log.warn('a queue connection closed from its own handler did not close', e, {
          queue: this.name,
          driver: this.tech,
        });
      });
      return;
    }
    await closing;
  }

  /**
   * Waits for one phase of a close (`dsr.10.3`): the workers or the driver's close. Without a
   * limit it waits until the phase ends. Past the limit it stops waiting with one warning and
   * aborts `controller`; the driver forgot its client already, so a later `connect` opens a new
   * one, and a half-open socket never holds the shutdown until SIGKILL.
   * @param work the phase.
   * @param timeoutMs how long to wait for it; none: until it ends.
   * @param phase the name of the phase, for the warning.
   * @param controller aborted when the phase is given up.
   * @param isCallLimit whether the limit is `callTimeoutMs` (the warning says so), not the budget.
   */
  private async _waitForClosePhase(
    work: Promise<unknown>,
    timeoutMs: number | undefined,
    phase: string,
    controller?: AbortController,
    isCallLimit = false,
  ): Promise<void> {
    if (timeoutMs === undefined) {
      await work;
      return;
    }
    if (await timeLimits.outlasts(work, timeoutMs)) {
      controller?.abort();
      const message = isCallLimit
        ? 'a queue connection did not close within callTimeoutMs; the close is given up'
        : 'queue cleanup outlasted the close budget';
      log.warn(message, { queue: this.name, driver: this.tech, phase, timeoutMs });
      return;
    }
    await work;
  }

  /**
   * Opens the connection of the driver; the base calls it from `connect`. Does nothing when it is
   * open. A driver loads its library here (`await import(...)`, types with `import type`), so an
   * application whose connection never opens never loads it. It ends as soon as `signal` aborts (a
   * close, or a caller that gave the open up) and leaves nothing open then: until it ends, no other
   * open begins.
   */
  protected abstract open(signal?: AbortSignal): Promise<void>;

  /** `QUEUE_EAGER` and `QUEUE_LISTENERS`, once the config is loaded. */
  private _queueAreaSettings(): QueueConfig | undefined {
    return config.isLoaded ? config.get(QueueConfig) : undefined;
  }

  /**
   * Tells the base that the connection uses an attached connection of another area (`dsr.5.5`),
   * e.g. `markShared('cache', shared.name)`; the `opened` event of the hooks names it. A driver
   * calls it in `open`, where it decides to share.
   */
  protected markShared(area: string, name: string): void {
    this._queueSharedWith = { area, name };
  }

  /**
   * Waits `ms`, or less when `signal` aborts meanwhile; never rejects (`retryTool.wait` of
   * `@leyyo/util-retry`).
   */
  protected wait(ms: number, signal?: AbortSignal): Promise<void> {
    return retryTool.wait(ms, signal);
  }

  /**
   * The wait after the `failures`-th failure in a row of a reconnect, a receive or a listener: 1 s,
   * doubled every time up to 30 s, spread by ±20 % so the pods that lost the server together do not
   * come back together (`retryTool.delayOf` of `@leyyo/util-retry`).
   */
  protected retryDelayOf(failures: number): number {
    return retryTool.delayOf(RECONNECT_RETRY, failures);
  }

  /**
   * A cache per queue with the bound of `maxQueues` (`QueueCache`), for what a driver keeps per
   * queue. `onEvict` releases an evicted entry (closes a client).
   * @param what what is cached, for the logs (`queues`).
   */
  protected queueCache<V>(
    what: string,
    onEvict?: (value: V, queue: string) => Promise<void> | void,
  ): QueueCache<V> {
    return new QueueCacheImpl<V>(
      { queue: this.name, cache: what },
      () => this.resolved().maxQueues ?? MAX_QUEUES,
      onEvict,
    );
  }

  /**
   * Runs one call of the driver within `callTimeoutMs` (`dsr.10.3`). Past it the call's `signal`
   * is aborted (for a library that takes one) and the call fails with `QueueTimeoutError`; what it
   * still answers later goes to `onLate` (a worker that started is stopped there), and a late
   * failure is dropped.
   * @param op the name of the call, for the error.
   * @throws {QueueTimeoutError} When the call took longer.
   */
  protected async bounded<T>(
    op: string,
    work: (signal: AbortSignal) => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
  ): Promise<T> {
    const timeoutMs = this.resolved().callTimeoutMs ?? CALL_TIMEOUT_MS;
    const controller = new AbortController();
    const running = Promise.resolve().then(() => work(controller.signal));
    if (timeoutMs === 0) {
      return running;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const first = await Promise.race([
        running.then((value) => ({ value })),
        new Promise<typeof LATE>((resolve) => {
          timer = setTimeout(() => {
            resolve(LATE);
          }, timeoutMs);
        }),
      ]);
      if (first !== LATE) {
        return first.value;
      }
    } finally {
      clearTimeout(timer);
    }
    const error = new QueueTimeoutError({
      connection: this.name,
      driver: this.tech,
      op,
      timeoutMs,
    });
    controller.abort(error);
    running
      .then(
        (value) => onLate?.(value),
        () => undefined,
      )
      .catch((e: unknown) => {
        log.warn('what a timed-out call made later could not be released', e, {
          queue: this.name,
          driver: this.tech,
          op,
        });
      });
    throw error;
  }

  /**
   * The workers of this pod and how they are doing, for the health check of the connection. A
   * worker is alive while it takes jobs, whether or not a handler runs; one paused by the hub is
   * not down. The jobs waiting in the queue of a running worker are read where the driver reads
   * them cheaply (`WireProcessor.waiting`), within `callTimeoutMs`, and set on the metric
   * `queue_jobs_waiting`; a count that cannot be read is left out, never a failure.
   */
  async workers(signal?: AbortSignal): Promise<readonly QueueWorkerState[]> {
    return Promise.all(
      [...this._queueReaders].map((reader) => {
        const processor = reader.processor;
        const status: WorkerStatus = reader.isStarting
          ? 'starting'
          : reader.isPaused
            ? messagingCommandTool.pauseOf('queue', reader.endpoint) === undefined
              ? 'down'
              : 'paused'
            : processor === undefined || processor.isRunning?.() === false
              ? 'down'
              : 'running';
        return this._queueStateOf(reader.turns, status, processor, signal);
      }),
    );
  }

  /** The state of one worker, with the jobs waiting when it runs and the driver reads them. */
  private async _queueStateOf(
    turns: QueueTurns,
    status: WorkerStatus,
    processor: WireProcessor | undefined,
    signal: AbortSignal | undefined,
  ): Promise<QueueWorkerState> {
    const state: QueueWorkerState = { queue: turns.queue, status, handling: turns.active.size };
    if (status !== 'running' || processor?.waiting === undefined || signal?.aborted === true) {
      return state;
    }
    try {
      const waiting = await this.bounded(
        'waiting',
        (own) =>
          processor.waiting?.(signal === undefined ? own : AbortSignal.any([own, signal])) ??
          Promise.resolve(0),
      );
      queueMetrics.waiting(this.name, turns.queue, waiting);
      return { ...state, waiting };
    } catch {
      // The count is a detail: a worker whose queue could not be read is still reported.
      return state;
    }
  }

  /**
   * Asks the server for an answer (`sendPing`, a cheap call that reads and writes no job) within
   * `callTimeoutMs`; the health check of the connection.
   * @throws {QueueUnavailableError} When it does not answer.
   * @throws {QueueTimeoutError} When it does not answer in time.
   */
  async ping(): Promise<void> {
    await this._queueRun('ping', () => this.sendPing());
  }

  /**
   * Adds a job and answers its id. The queue may be given by its policy; a service outside its
   * writers is warned about once, the job is still added.
   * @throws {DeveloperError} `leyyo.queue.invalid-queue`, `leyyo.queue.reserved-header`,
   * `leyyo.queue.invalid-options`, `leyyo.queue.no-priority` for a priority on a driver without
   * priorities, `leyyo.queue.no-unique-key` for a key on a driver without unique keys.
   * @throws {QueueUnavailableError} When the server does not take it.
   *
   * With `options.tx` the job is written into an outbox of `@leyyo/outbox` in the caller's
   * transaction instead (`main`, or the outbox `.outbox('name')` names), and the id answered is its
   * id in the outbox, not in the queue; it travels as the job's `event-id` header. The relay adds
   * the job once the transaction committed and the queue is reachable.
   * @throws {DeveloperError} `leyyo.queue.outbox-isolated` for a `tx` in an isolated worker,
   * `leyyo.outbox.unknown` for an outbox name never attached, and the errors of the outbox's
   * store as they are.
   */
  async add<D>(queue: MessagingTarget, input: AddInput<D>, options?: AddOptions): Promise<string> {
    const [id] = await this.addMany(queue, [input], options);
    return id ?? '';
  }

  /**
   * Adds jobs of one queue together and answers their ids, in the same order; with `options.tx`
   * into the outbox, as `add`.
   */
  async addMany<D>(
    target: MessagingTarget,
    inputs: readonly AddInput<D>[],
    options?: AddOptions,
  ): Promise<string[]> {
    if (options?.tx !== undefined) {
      return this._queueAddInTransaction(target, inputs, options.tx);
    }
    if (queueRelay.isActive) {
      // An isolated worker adds through the main thread's open connection (common-1463).
      return queueRelay.add(this.name, target, inputs);
    }
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    messagingPolicyTool.warnUsed('queue', target, 'writer');
    if (inputs.length === 0) {
      return [];
    }
    const jobs = inputs.map((i) => this._queueWire(i));
    const ids = await this._queueEnqueue(queue, jobs);
    this._queueWriterOf(queue, messagingPolicyTool.policyOf(target))();
    return ids;
  }

  /** Adds jobs on the server and counts them. */
  private async _queueEnqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const ids = await this._queueRun('add', () => this.enqueue(queue, jobs));
    queueMetrics.added(this.name, queue, ids.length);
    return ids;
  }

  /**
   * Writes jobs into the outbox in the caller's transaction (`add` with `tx`): checked as an add
   * is, so a wrong job fails the caller's call, not the relay later.
   */
  private async _queueAddInTransaction<D>(
    target: MessagingTarget,
    inputs: readonly AddInput<D>[],
    tx: QueueTransaction,
  ): Promise<string[]> {
    if (queueRelay.isActive) {
      throw new DeveloperError(
        'leyyo.queue.outbox-isolated',
        'An isolated worker adds no job in a transaction',
        {
          connection: this.name,
          driver: this.tech,
          hint: 'The adds of an isolated worker go to the main thread, which cannot write into the transaction of the worker.',
          fix: 'Add the job in a transaction on the main thread, or add it without tx after the transaction committed.',
        },
      );
    }
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    messagingPolicyTool.warnUsed('queue', target, 'writer');
    if (inputs.length === 0) {
      return [];
    }
    // Checked as an add is, so a wrong job fails the caller's call, not the relay later.
    for (const input of inputs) {
      this._queueWire(input);
    }
    const writer = outboxes.get(this._queueOutboxName).in(tx);
    const ids: string[] = [];
    for (const input of inputs) {
      ids.push(
        await writer.enqueue(queue, this._queueOutboxInput(input), {
          connection: this.name,
          ...(input.key === undefined ? {} : { orderKey: input.key }),
        }),
      );
    }
    return ids;
  }

  /**
   * A job as the outbox keeps it: the outbox writes it as JSON, which turns a `Date` into text, so
   * a deadline goes in as epoch milliseconds and the relay's add reads it as it was given.
   */
  private _queueOutboxInput<D>(input: AddInput<D>): AddInput<D> {
    return input.deadline instanceof Date
      ? { ...input, deadline: input.deadline.getTime() }
      : input;
  }

  /**
   * Adds jobs that wait for other jobs: each runs once the jobs of its `dependsOn` completed. The
   * jobs may be in several queues. Answers the id of every job by its `ref`.
   * @throws {DeveloperError} `leyyo.queue.no-flows` on a driver without flows,
   * `leyyo.queue.invalid-flow` for refs that are not a tree, and the errors of `add`.
   * @throws {QueueUnavailableError} When the server does not take them.
   */
  async addFlow(jobs: readonly FlowJobInput[]): Promise<Record<string, string>> {
    if (queueRelay.isActive) {
      // An isolated worker adds through the main thread's open connection (common-1463).
      return queueRelay.addFlow(this.name, jobs);
    }
    if (!this.hasFlows) {
      throw this._queueUnsupported('flows', { jobs: jobs.length });
    }
    if (jobs.length === 0) {
      return {};
    }
    const wire = this._queueFlowOf(jobs);
    const ids = await this._queueRun('addFlow', () => this.enqueueFlow(wire));
    const counts = new Map<string, number>();
    for (const job of wire) {
      counts.set(job.queue, (counts.get(job.queue) ?? 0) + 1);
    }
    for (const [queue, count] of counts) {
      queueMetrics.added(this.name, queue, count);
    }
    for (const job of jobs) {
      const queue = messagingPolicyTool.nameOf(job.queue);
      this._queueWriterOf(queue, messagingPolicyTool.policyOf(job.queue))();
    }
    return ids;
  }

  /**
   * A page of the failed jobs of a queue, the latest first.
   * In an isolated worker it is made on the main thread's connection of the same name.
   * @throws {DeveloperError} `leyyo.queue.no-failed-jobs` on a driver that cannot list them.
   */
  async listFailed(target: MessagingTarget, query: FailedJobQuery = {}): Promise<FailedJobPage> {
    if (queueRelay.isActive) {
      // An isolated worker calls the main thread's open connection (common-1683).
      return queueRelay.listFailed(this.name, target, query);
    }
    const queue = this._queueFailedOf(target);
    // Out-of-range values are corrected, never refused (`pag.2.7`).
    const limit = Math.min(
      MAX_FAILED_PAGE,
      Math.max(
        1,
        Math.trunc(Number.isFinite(query.limit) ? (query.limit ?? 0) : DEFAULT_FAILED_PAGE),
      ),
    );
    const offset = Math.max(0, Math.trunc(Number.isFinite(query.offset) ? (query.offset ?? 0) : 0));
    const found = await this._queueRun('listFailed', () =>
      this.findFailedJobs(queue, limit, offset),
    );
    return { items: found.items, pagination: { limit, offset, total: found.total } };
  }

  /**
   * Tries failed jobs of a queue again, from their first try; an id that is not a failed job of
   * the queue is skipped.
   * In an isolated worker it is made on the main thread's connection of the same name.
   * @throws {DeveloperError} `leyyo.queue.no-failed-jobs`, `leyyo.queue.invalid-options`.
   */
  async retryFailed(target: MessagingTarget, ids: readonly string[]): Promise<void> {
    if (queueRelay.isActive) {
      // An isolated worker calls the main thread's open connection (common-1683).
      return queueRelay.retryFailed(this.name, target, ids);
    }
    const queue = this._queueFailedOf(target);
    this._queueCheckIds(ids);
    if (ids.length > 0) {
      await this._queueRun('retryFailed', () => this.retryFailedJobs(queue, ids));
    }
  }

  /**
   * Removes failed jobs of a queue; an id that is not a failed job of the queue is skipped.
   * In an isolated worker it is made on the main thread's connection of the same name.
   * @throws {DeveloperError} `leyyo.queue.no-failed-jobs`, `leyyo.queue.invalid-options`.
   */
  async removeFailed(target: MessagingTarget, ids: readonly string[]): Promise<void> {
    if (queueRelay.isActive) {
      // An isolated worker calls the main thread's open connection (common-1683).
      return queueRelay.removeFailed(this.name, target, ids);
    }
    const queue = this._queueFailedOf(target);
    this._queueCheckIds(ids);
    if (ids.length > 0) {
      await this._queueRun('removeFailed', () => this.removeFailedJobs(queue, ids));
    }
  }

  /**
   * Takes a job out of its queue before it runs: a job that waits to be taken, waits for its
   * `delayMs` or waits for its next try is removed and never runs. A job that runs now finishes as
   * it would (its handler is never stopped by it), and a job that ended, or an id the queue never
   * had, is skipped. Answers whether the job was removed.
   * In an isolated worker it is made on the main thread's connection of the same name.
   * @throws {DeveloperError} `leyyo.queue.no-cancel` on a driver that cannot remove a job by its
   * id (`hasCancel` is false: SQS, QStash), `leyyo.queue.invalid-options` for an empty id.
   * @throws {QueueUnavailableError} When the server does not answer.
   */
  async cancel(target: MessagingTarget, id: string): Promise<boolean> {
    if (queueRelay.isActive) {
      // An isolated worker calls the main thread's open connection (common-1683).
      return queueRelay.cancel(this.name, target, id);
    }
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    if (!this.hasCancel) {
      throw this._queueUnsupported('cancel', { queueName: queue });
    }
    if (typeof id !== 'string' || id.length === 0) {
      throw new DeveloperError('leyyo.queue.invalid-options', 'A job id is a non-empty string', {
        option: 'id',
        hint: 'A job is cancelled by the id that add(...) answered.',
        fix: 'Pass the id add(...) answered: const id = await queue.add(name, { data, delayMs }); await queue.cancel(name, id).',
      });
    }
    return this._queueRun('cancel', () => this.cancelJob(queue, id));
  }

  /** The queue of a call on failed jobs, on a driver that has them. */
  private _queueFailedOf(target: MessagingTarget): string {
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    if (!this.hasFailedJobs) {
      throw this._queueUnsupported('failed-jobs');
    }
    return queue;
  }

  /** Checks the ids of a call on failed jobs. */
  private _queueCheckIds(ids: readonly string[]): void {
    if (
      !Array.isArray(ids) ||
      ids.length > MAX_FAILED_IDS ||
      !ids.every((i) => typeof i === 'string' && i.length > 0)
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        `ids are a list of at most ${String(MAX_FAILED_IDS)} job ids`,
        {
          option: 'ids',
          hint: 'Failed jobs are tried again or removed by their ids, as listFailed(...) answers them.',
          fix: `Pass the ids of listFailed(...) items, at most ${String(MAX_FAILED_IDS)} at a time.`,
        },
      );
    }
  }

  /**
   * The wire jobs of a flow.
   * @throws {DeveloperError} `leyyo.queue.invalid-flow`.
   */
  private _queueFlowOf(jobs: readonly FlowJobInput[]): WireFlowJob[] {
    const invalid = (reason: string): DeveloperError =>
      new DeveloperError('leyyo.queue.invalid-flow', `Invalid flow: ${reason}`, {
        connection: this.name,
        driver: this.tech,
        hint: 'A flow is a tree: each job has a ref of its own and is waited for by one job at most, so every driver can run it.',
        fix: "Give each job a unique ref and list in dependsOn only refs of the same flow, each in one dependsOn: addFlow([{ queue: 'reports.build', ref: 'report', data, dependsOn: ['a', 'b'] }, { queue: 'reports.fetch', ref: 'a', data }, { queue: 'reports.fetch', ref: 'b', data }]).",
      });
    if (jobs.length > MAX_FLOW_JOBS) {
      throw invalid(`a flow has at most ${String(MAX_FLOW_JOBS)} jobs`);
    }
    const refs = new Set<string>();
    for (const job of jobs) {
      if (typeof job.ref !== 'string' || job.ref.length === 0 || job.ref.length > MAX_KEY_LENGTH) {
        throw invalid(`a ref is 1 to ${String(MAX_KEY_LENGTH)} characters`);
      }
      if (refs.has(job.ref)) {
        throw invalid(`the ref ${job.ref} is given twice`);
      }
      refs.add(job.ref);
    }
    const waitedBy = new Map<string, string>();
    for (const job of jobs) {
      for (const ref of job.dependsOn ?? []) {
        if (!refs.has(ref) || ref === job.ref) {
          throw invalid(`${job.ref} depends on ${ref}, which is not another job of the flow`);
        }
        const other = waitedBy.get(ref);
        if (other !== undefined) {
          throw invalid(`${ref} is waited for by ${other} and ${job.ref}; a job by one at most`);
        }
        waitedBy.set(ref, job.ref);
      }
    }
    // Every job leads up to a root through the jobs waiting for it; a cycle never does.
    for (const ref of refs) {
      const seen = new Set<string>();
      for (let at: string | undefined = ref; at !== undefined; at = waitedBy.get(at)) {
        if (seen.has(at)) {
          throw invalid(`the jobs of ${ref} wait for each other`);
        }
        seen.add(at);
      }
    }
    return jobs.map((job) => {
      const queue = messagingPolicyTool.nameOf(job.queue);
      this._queueCheckName(queue);
      messagingPolicyTool.warnUsed('queue', job.queue, 'writer');
      const rest = { ...job } as Partial<FlowJobInput> & {
        key?: unknown;
        throttleMs?: unknown;
        debounceMs?: unknown;
      };
      if (
        rest.key !== undefined ||
        rest.throttleMs !== undefined ||
        rest.debounceMs !== undefined
      ) {
        throw invalid(`${job.ref} has a key; jobs of a flow have none`);
      }
      return {
        ...this._queueWire(job),
        queue,
        ref: job.ref,
        dependsOn: [...(job.dependsOn ?? [])],
      };
    });
  }

  /**
   * The developer error of a feature the driver has not, with the key of that feature
   * (`leyyo.queue.no-flows`, ...).
   * @param feature - The feature asked for.
   * @param details - What was asked, added to the params (the option, the number of jobs).
   */
  private _queueUnsupported(feature: QueueFeature, details: ErrorParams = {}): DeveloperError {
    const queue = this.name;
    switch (feature) {
      case 'flows':
        return new DeveloperError('leyyo.queue.no-flows', `The ${this.tech} driver has no flows`, {
          connection: queue,
          driver: this.tech,
          ...details,
          hint: `A flow adds jobs that wait for each other; the ${this.tech} system cannot make a job wait for another (hasFlows is false), so the flow is refused rather than added as loose jobs.`,
          fix: 'Check queue.hasFlows first and add the jobs one by one, adding the next from the handler of the one before; or use a driver with flows (@leyyo/queue-bullmq, @leyyo/queue-pgboss).',
        });
      case 'failed-jobs':
        return new DeveloperError(
          'leyyo.queue.no-failed-jobs',
          `The ${this.tech} driver cannot list failed jobs`,
          {
            connection: queue,
            driver: this.tech,
            ...details,
            hint: `The ${this.tech} system keeps no list of failed jobs that a driver can read, try again or remove (hasFailedJobs is false).`,
            fix: 'Check queue.hasFailedJobs first and read the failed jobs in the system itself, or use a driver that lists them (@leyyo/queue-bullmq, @leyyo/queue-pgboss).',
          },
        );
      case 'groups':
        return new DeveloperError(
          'leyyo.queue.no-groups',
          `The ${this.tech} driver has no job groups`,
          {
            connection: queue,
            driver: this.tech,
            ...details,
            hint: `The ${this.tech} system cannot limit how many jobs of one group run at a time (hasGroups is false); a group or a groupConcurrency is refused rather than ignored.`,
            fix: 'Check queue.hasGroups first and leave group (of a job) and groupConcurrency (of a worker) out, or use a driver with groups (@leyyo/queue-pgboss).',
          },
        );
      case 'rate-limit':
        return new DeveloperError(
          'leyyo.queue.no-rate-limit',
          `The ${this.tech} driver has no rate limit`,
          {
            connection: queue,
            driver: this.tech,
            ...details,
            hint: `The ${this.tech} system cannot limit how many jobs start in a time window (hasRateLimit is false); a rateLimit is refused rather than ignored.`,
            fix: 'Check queue.hasRateLimit first and leave rateLimit out of the worker options, or use a driver with a rate limit (@leyyo/queue-bullmq).',
          },
        );
      case 'key-windows':
        return new DeveloperError(
          'leyyo.queue.no-key-windows',
          `The ${this.tech} driver has no throttle of a key`,
          {
            connection: queue,
            driver: this.tech,
            ...details,
            hint: `The ${this.tech} system cannot hold a key for a time window (hasKeyWindows is false), so a throttleMs would not stop the next job of the key.`,
            fix: 'Check queue.hasKeyWindows first and leave throttleMs out, or use a driver with key windows (@leyyo/queue-bullmq, @leyyo/queue-pgboss).',
          },
        );
      case 'cancel':
        return new DeveloperError(
          'leyyo.queue.no-cancel',
          `The ${this.tech} driver cannot take a job out of its queue`,
          {
            connection: queue,
            driver: this.tech,
            ...details,
            hint: `The ${this.tech} system cannot remove a waiting or delayed job by its id (hasCancel is false), so a cancel would not stop the job.`,
            fix: 'Check queue.hasCancel first and let the handler skip a job that is no longer wanted (read the state it depends on), or use a driver that cancels (@leyyo/queue-bullmq, @leyyo/queue-pgboss).',
          },
        );
      case 'debounce':
        return new DeveloperError(
          'leyyo.queue.no-debounce',
          `The ${this.tech} driver has no debounce of a key`,
          {
            connection: queue,
            driver: this.tech,
            ...details,
            hint: `The ${this.tech} system cannot replace the data of a waiting job of the same key (hasDebounce is false), so a debounceMs would not collect the adds into one job.`,
            fix: 'Check queue.hasDebounce first and leave debounceMs out, or use a driver with debounce (@leyyo/queue-bullmq, @leyyo/queue-pgboss).',
          },
        );
    }
  }

  /**
   * Declares that the service adds jobs to the queue, before its first job: the central
   * application learns of the producer at start (`@Enqueue` does it at bootstrap).
   * @throws {DeveloperError} `leyyo.queue.invalid-queue`, and `leyyo.core.messaging.not-allowed`
   * when the service is not among the writers of the queue's policy.
   */
  declare(target: MessagingTarget): void {
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    messagingPolicyTool.checkDeclared('queue', target, 'writer');
    const policy = messagingPolicyTool.policyOf(target);
    // Kept, so a hook attached later still learns of it.
    if (this._queueDeclared.size < MAX_DECLARED || this._queueDeclared.has(queue)) {
      this._queueDeclared.set(queue, policy);
    }
    messagingHookTool.declared(queueHooks, this._queueWriterEndpoint(queue, policy));
  }

  /**
   * The producer side of a queue, made on its first add. At most `maxQueues` are
   * kept, the least recently used dropped first; a dropped one is made again on the next add.
   */
  private _queueWriterOf(queue: string, policy: MessagingPolicy | undefined): () => void {
    let marker = this._queueWriters.get(queue);
    if (marker === undefined) {
      marker = messagingHookTool.observer(queueHooks, this._queueWriterEndpoint(queue, policy));
      this._queueWriters.set(queue, marker);
    }
    return marker;
  }

  /** The endpoints of the living workers and of the declared writers; none after a close. */
  private _queueEndpoints(): MessagingEndpointInput[] {
    if (this._queueIsClosed) {
      return [];
    }
    const writers = [...this._queueDeclared].map(([queue, policy]) =>
      this._queueWriterEndpoint(queue, policy),
    );
    return [...[...this._queueReaders].map((r) => r.endpoint), ...writers];
  }

  /** The endpoint of the producer side of a queue. */
  private _queueWriterEndpoint(
    queue: string,
    policy: MessagingPolicy | undefined,
  ): MessagingEndpointInput {
    return {
      area: 'queue',
      tech: this.tech,
      source: this.name,
      role: 'writer',
      target: queue,
      ...(policy === undefined ? {} : { policy }),
      own: this._queueOwnHooks,
    };
  }

  /**
   * What the queue knows about a job, or `undefined` when it has none (never added, or removed
   * after the time the system keeps finished jobs).
   * In an isolated worker it is made on the main thread's connection of the same name.
   * @throws {DeveloperError} `leyyo.queue.no-job-state` on a driver that cannot tell.
   */
  async findJob(target: MessagingTarget, id: string): Promise<JobInfo | undefined> {
    if (queueRelay.isActive) {
      // An isolated worker calls the main thread's open connection (common-1683).
      return queueRelay.findJob(this.name, target, id);
    }
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    if (!this.hasJobState) {
      throw new DeveloperError(
        'leyyo.queue.no-job-state',
        `The ${this.tech} driver cannot tell where a job is`,
        {
          connection: this.name,
          driver: this.tech,
          hint: `The ${this.tech} system cannot read a job by its id (hasJobState is false).`,
          fix: 'Check hasJobState before findJob(...), keep the state of the job yourself (e.g. from its handler), or use a driver with job states (QueueBullmq, QueuePgboss).',
        },
      );
    }
    return this._queueRun('findJob', () => this.readJob(queue, id));
  }

  /**
   * Starts a worker of a queue in this process.
   * @throws {DeveloperError} `leyyo.queue.invalid-queue`, `leyyo.queue.invalid-options`, and
   * `leyyo.core.messaging.not-allowed` when the service is not among the readers of the queue's
   * policy, and `leyyo.queue.request-inbound` for one in `pull` mode on a connection of the request
   * scope.
   * @throws {QueueUnavailableError} When the server does not take it.
   */
  async process<D>(options: ProcessOptions<D>): Promise<Processor> {
    if ((options.mode ?? 'pull') === 'pull') {
      this._queueCheckInboundScope();
    }
    const queue = messagingPolicyTool.nameOf(options.queue);
    const policy = messagingPolicyTool.policyOf(options.queue);
    this._queueCheckName(queue);
    messagingPolicyTool.checkDeclared('queue', options.queue, 'reader');
    const concurrency = options.concurrency ?? 1;
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
      throw new DeveloperError('leyyo.queue.invalid-options', 'concurrency is a positive integer', {
        option: 'concurrency',
        value: concurrency,
        hint: 'concurrency is how many jobs of the queue this process runs at the same time; at least 1.',
        fix: `Pass a positive integer: process({ queue: '${queue}', concurrency: 5, handler }), or leave it out for 1.`,
      });
    }
    // The worker is reported to the hooks as a reader of its queue (`docs/hooks.md` of
    // leyyo/common-mono, section 7): declared here, observed at its first job.
    const endpoint: MessagingEndpointInput = {
      area: 'queue',
      tech: this.tech,
      source: this.name,
      role: 'reader',
      target: queue,
      ...(options.reason === undefined ? {} : { reason: options.reason }),
      ...(policy === undefined ? {} : { policy }),
      own: this._queueOwnHooks,
    };
    messagingHookTool.declared(queueHooks, endpoint);
    const mode = this._queueModeOf(queue, options);
    const limits = mode === 'push' ? {} : this._queueLimitsOf(queue, options);
    const observe = messagingHookTool.observer(queueHooks, endpoint);
    const turns: QueueTurns = { queue, active: new Set() };
    const start = async (): Promise<WireProcessor> => {
      // Aborted when this worker stops: a timed-out try that still runs no longer holds its slot.
      const stopping = new AbortController();
      const onJob = (job: WireReceived): Promise<JobOutcome> => {
        observe();
        const turn: QueueTurn = { owner: turns, halt: new AbortController() };
        if (turns.halted !== undefined) {
          // Handed to a worker that stops: its handler is told at once.
          turn.halt.abort(turns.halted);
        }
        turns.active.add(turn);
        return this._queueTurns
          .run(turn, () =>
            this._queueHandle(queue, job, options.handler, {
              stopping: stopping.signal,
              halt: turn.halt.signal,
            }),
          )
          .finally(() => {
            turns.active.delete(turn);
          });
      };
      const push = mode === 'push' ? this._queuePush(queue, concurrency, onJob) : undefined;
      const processor =
        push ??
        (await this._queueRun(
          'process',
          () => this.work({ queue, concurrency, ...limits, onJob }),
          // A worker that started after its call timed out must not take jobs.
          (late) => {
            stopping.abort();
            const stopped = late.stop();
            this._queueHalt(turns);
            return stopped;
          },
        ));
      const wrapped: WireProcessor = {
        stop: (signal) => {
          stopping.abort();
          return processor.stop(signal);
        },
        ...(processor.isRunning === undefined
          ? {}
          : { isRunning: () => processor.isRunning?.() ?? true }),
        ...(processor.waiting === undefined
          ? {}
          : { waiting: (signal) => processor.waiting?.(signal) ?? Promise.resolve(0) }),
      };
      this._queueTurnsOf.set(wrapped, turns);
      if (push !== undefined) {
        this._queuePushes.set(wrapped, push);
      }
      return wrapped;
    };
    // The hub may pause the worker; it starts paused when a pause holds. Its jobs wait in the
    // queue meanwhile, so none is lost (a queue that pushes its jobs, QStash, keeps trying them
    // and may run out of tries). It is known before it starts, so a pause or a close
    // meanwhile reaches it.
    const reader: QueueReader = {
      endpoint,
      turns,
      start,
      processor: undefined,
      isPaused: false,
      isStarting: false,
    };
    this._queueReaders.add(reader);
    const held = messagingCommandTool.pauseOf('queue', endpoint);
    if (held === undefined) {
      let processor: WireProcessor;
      reader.isStarting = true;
      try {
        processor = await start();
      } catch (e) {
        this._queueReaders.delete(reader);
        throw e;
      } finally {
        reader.isStarting = false;
      }
      if (this._queueIsWanted(reader)) {
        reader.processor = processor;
        this._queueProcessors.add(processor);
      } else {
        // Paused or closed while it started: a resume starts it again.
        await processor.stop();
      }
    } else {
      reader.isPaused = true;
      this._queueTellPaused(reader, held, true);
    }
    return {
      queue,
      deliver: async (jobs) => {
        if (mode !== 'push') {
          throw new DeveloperError(
            'leyyo.queue.not-push',
            'The worker takes its jobs from the queue itself',
            {
              connection: this.name,
              driver: this.tech,
              name: queue,
              hint: 'A worker of mode pull takes its jobs through the driver; a job pushed to it as well could run twice.',
              fix: `Start the worker with process({ queue: '${queue}', mode: 'push', handler }) (or workers.useMode('push') before the start) where the platform pushes the jobs.`,
            },
          );
        }
        this._queueCheckReceived(queue, jobs);
        const processor = reader.processor;
        const push = processor === undefined ? undefined : this._queuePushes.get(processor);
        if (push === undefined) {
          // Paused, stopped or closed: the platform delivers the jobs again later.
          return jobs.map(() => this._queueStoppedOutcome(queue));
        }
        return push.deliver(jobs);
      },
      stop: async () => {
        this._queueReaders.delete(reader);
        reader.resuming?.abort();
        const processor = reader.processor;
        reader.processor = undefined;
        if (processor !== undefined && this._queueProcessors.delete(processor)) {
          await this._queueStopWire(processor);
        }
      },
    };
  }

  /**
   * The delivery mode of a worker.
   * @throws {DeveloperError} `leyyo.queue.invalid-options` for another mode, or for group or rate
   * limits of a pushed worker.
   */
  private _queueModeOf(queue: string, options: ProcessOptions<never>): DeliveryMode {
    const mode = options.mode ?? 'pull';
    if (!(DeliveryModeItems as readonly string[]).includes(mode)) {
      throw new DeveloperError('leyyo.queue.invalid-options', "A mode is 'pull' or 'push'", {
        option: 'mode',
        value: mode,
        hint: 'pull starts a worker of the driver; push takes the jobs a platform hands over through deliver(...).',
        fix: `Give mode: 'pull' (the default) or 'push': process({ queue: '${queue}', mode: 'push', handler }).`,
      });
    }
    if (
      mode === 'push' &&
      (options.groupConcurrency !== undefined || options.rateLimit !== undefined)
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        'A pushed worker has no group or rate limits',
        {
          option: options.groupConcurrency === undefined ? 'rateLimit' : 'groupConcurrency',
          hint: 'The platform that pushes the jobs decides how many it hands over and when; the process cannot hold them back as a pulling worker does.',
          fix: 'Set the limits on the platform (its batch size and concurrency of the consumer), and leave groupConcurrency and rateLimit out of a worker of mode push.',
        },
      );
    }
    return mode;
  }

  /**
   * The in-process worker of `mode: 'push'`: runs the jobs handed to it, at most `concurrency` at
   * once; a timed-out try keeps its slot until its handler ends.
   */
  private _queuePush(
    queue: string,
    concurrency: number,
    onJob: (job: WireReceived) => Promise<JobOutcome>,
  ): QueuePush {
    const running = new Set<Promise<JobOutcome>>();
    const waiting: (() => void)[] = [];
    let isStopped = false;
    const one = async (job: WireReceived): Promise<JobOutcome> => {
      while (!isStopped && running.size >= concurrency) {
        await new Promise<void>((resolve) => {
          waiting.push(resolve);
        });
      }
      if (isStopped) {
        return this._queueStoppedOutcome(queue);
      }
      const run = onJob(job).then(async (outcome) => {
        if (!outcome.isOk && outcome.overrun !== undefined) {
          await outcome.overrun;
        }
        return outcome;
      });
      running.add(run);
      try {
        return await run;
      } finally {
        running.delete(run);
        waiting.shift()?.();
      }
    };
    return {
      deliver: (jobs) => Promise.all(jobs.map(one)),
      stop: async () => {
        isStopped = true;
        for (const resume of waiting.splice(0)) {
          resume();
        }
        await Promise.allSettled([...running]);
      },
    };
  }

  /** The answer for a pushed job no worker runs now: a failed try, delivered again later. */
  private _queueStoppedOutcome(queue: string): JobOutcome {
    return {
      isOk: false,
      error: new QueueWorkerStoppedError({ connection: this.name, driver: this.tech, name: queue }),
      isFinal: false,
    };
  }

  /**
   * Checks the jobs a platform pushed.
   * @throws {DeveloperError} `leyyo.queue.invalid-options`.
   */
  private _queueCheckReceived(queue: string, jobs: readonly WireReceived[]): void {
    const isValid =
      Array.isArray(jobs) &&
      jobs.every((given: unknown) => {
        if (typeof given !== 'object' || given === null) {
          return false;
        }
        // Built by the host from a platform's message: every field is checked, not trusted.
        const j = given as Partial<WireReceived>;
        return (
          typeof j.id === 'string' &&
          typeof j.value === 'string' &&
          typeof j.headers === 'object' &&
          (j.headers as unknown) !== null &&
          Number.isSafeInteger(j.attempt) &&
          (j.attempt ?? 0) >= 1 &&
          Number.isSafeInteger(j.retries) &&
          (j.retries ?? -1) >= 0
        );
      });
    if (!isValid) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        'Pushed jobs are a list of WireReceived',
        {
          option: 'jobs',
          name: queue,
          hint: 'Each pushed job needs its id, its body as text (value), its headers, its try (attempt, from 1) and its retries (from 0), read from the message of the platform.',
          fix: "Build each from the platform's message: { id: message.id, value: message.body, headers: message.headers, attempt: message.attempts, retries: 3 }.",
        },
      );
    }
  }

  /**
   * Stops a worker of the driver. Called from one of its own handlers, the driver's stop waits for
   * that handler to end, so it is begun and not waited for: it ends after the handler, and a
   * failure of it is logged.
   */
  private async _queueStopWire(processor: WireProcessor, signal?: AbortSignal): Promise<void> {
    const isOwnTurn = this._queueIsOwnTurn(processor);
    // Takes no more jobs first, then tells the running handlers, so the stop waits for them only
    // until they end or their grace passed, never until their timeout.
    const stopped = processor.stop(signal);
    const turns = this._queueTurnsOf.get(processor);
    if (turns !== undefined) {
      this._queueHalt(turns);
    }
    if (!isOwnTurn) {
      await stopped;
      return;
    }
    stopped.catch((e: unknown) => {
      log.warn('a queue worker stopped from its own handler did not stop', e, {
        queue: this.name,
        driver: this.tech,
      });
    });
  }

  /**
   * Aborts the signals of a stopping worker's running handlers with `QueueWorkerStoppedError`,
   * except the caller's own (a handler that stops its own worker ends on its own), and of the jobs
   * the driver still hands it.
   */
  private _queueHalt(turns: QueueTurns): void {
    const error = new QueueWorkerStoppedError({
      connection: this.name,
      driver: this.tech,
      name: turns.queue,
    });
    turns.halted = error;
    const own = this._queueTurns.getStore();
    for (const turn of turns.active) {
      if (turn !== own) {
        turn.halt.abort(error);
      }
    }
  }

  /** Whether the caller runs inside a handler of the worker, on a job not finished yet. */
  private _queueIsOwnTurn(processor: WireProcessor): boolean {
    const turns = this._queueTurnsOf.get(processor);
    const turn = this._queueTurns.getStore();
    return turns !== undefined && turn?.owner === turns && turns.active.has(turn);
  }

  /**
   * The group concurrency and the rate limit of a worker.
   * @throws {DeveloperError} `leyyo.queue.no-groups`, `leyyo.queue.no-rate-limit`,
   * `leyyo.queue.invalid-options`.
   */
  private _queueLimitsOf(
    queue: string,
    options: ProcessOptions<never>,
  ): Pick<WireProcessOptions, 'groupConcurrency' | 'rateLimit'> {
    const { groupConcurrency, rateLimit } = options;
    if (groupConcurrency !== undefined) {
      if (!this.hasGroups) {
        throw this._queueUnsupported('groups', { option: 'groupConcurrency' });
      }
      this._queueCheckCount('groupConcurrency', groupConcurrency);
    }
    if (rateLimit !== undefined) {
      if (!this.hasRateLimit) {
        throw this._queueUnsupported('rate-limit', { option: 'rateLimit' });
      }
      this._queueCheckCount('rateLimit.max', rateLimit.max);
      this._queueCheckCount('rateLimit.durationMs', rateLimit.durationMs);
    }
    if (
      (groupConcurrency ?? 1) < 1 ||
      (rateLimit !== undefined && (rateLimit.max < 1 || rateLimit.durationMs < 1))
    ) {
      throw new DeveloperError('leyyo.queue.invalid-options', 'Limits of a worker are at least 1', {
        option: groupConcurrency === undefined ? 'rateLimit' : 'groupConcurrency',
        hint: 'A limit of 0 would never run a job.',
        fix: `Give at least 1: process({ queue: '${queue}', groupConcurrency: 2, rateLimit: { max: 10, durationMs: 1000 }, handler }).`,
      });
    }
    return {
      ...(groupConcurrency === undefined ? {} : { groupConcurrency }),
      ...(rateLimit === undefined
        ? {}
        : { rateLimit: { max: rateLimit.max, durationMs: rateLimit.durationMs } }),
    };
  }

  /** Stops the workers the command names; their jobs wait in the queue. */
  private async _queuePauseReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._queueReaders]) {
      if (!messagingCommandTool.matches(command, reader.endpoint)) {
        continue;
      }
      // A pause ends the tries of a failed resume; the next resume begins them again.
      reader.resuming?.abort();
      if (reader.isPaused) {
        continue;
      }
      reader.isPaused = true;
      const processor = reader.processor;
      reader.processor = undefined;
      if (processor !== undefined && this._queueProcessors.delete(processor)) {
        await processor.stop();
      }
      this._queueTellPaused(reader, command, true);
    }
  }

  /**
   * Starts again the paused workers the command names, when no other pause holds them. A worker
   * that cannot start is logged, stays paused (never a worker lost between the two states) and is
   * tried again in the background with a growing wait (`_queueRetryResume`), so it never stays
   * paused once nothing holds it; the other workers still resume.
   */
  private async _queueResumeReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._queueReaders]) {
      if (!messagingCommandTool.matches(command, reader.endpoint)) {
        continue;
      }
      const result = await this._queueTryResume(reader, command);
      if (result !== undefined) {
        log.error('a paused worker could not start again; trying later', result, {
          queue: this.name,
          driver: this.tech,
          name: reader.endpoint.target,
        });
        this._queueRetryResume(reader, command);
      }
    }
  }

  /**
   * One try to start a paused worker again: `undefined` when it runs or need not (it is not paused,
   * gone, or a pause holds it), otherwise why it could not start. It stays paused then.
   */
  private async _queueTryResume(
    reader: QueueReader,
    command: MessagingReaderCommand,
  ): Promise<unknown> {
    if (
      !reader.isPaused ||
      !this._queueReaders.has(reader) ||
      messagingCommandTool.pauseOf('queue', reader.endpoint) !== undefined
    ) {
      return undefined;
    }
    reader.isPaused = false;
    let processor: WireProcessor;
    reader.isStarting = true;
    try {
      processor = await reader.start();
    } catch (e) {
      reader.isPaused = true;
      return (
        e ?? new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'resume' })
      );
    } finally {
      reader.isStarting = false;
    }
    // Stopped or paused again meanwhile: the worker, the connection or a pause came first.
    if (!this._queueIsWanted(reader)) {
      await processor.stop();
      return undefined;
    }
    reader.processor = processor;
    this._queueProcessors.add(processor);
    this._queueTellPaused(reader, command, false);
    return undefined;
  }

  /**
   * Tries to start a worker whose resume failed again in the background, with the growing wait of
   * `retryDelayOf`, until it runs, a pause holds it, it is stopped or the connection closes. Each
   * failure is logged.
   */
  private _queueRetryResume(reader: QueueReader, command: MessagingReaderCommand): void {
    if (reader.resuming !== undefined && !reader.resuming.signal.aborted) {
      return;
    }
    const controller = new AbortController();
    reader.resuming = controller;
    const signal = controller.signal;
    // Read anew after every await: the compiler would narrow `signal.aborted`.
    const isStopped = (): boolean => signal.aborted;
    void (async () => {
      for (let failures = 1; !isStopped(); failures++) {
        await this.wait(this.retryDelayOf(failures), signal);
        if (isStopped()) {
          return;
        }
        let result: unknown;
        try {
          result = await this._queueTryResume(reader, command);
        } catch (e) {
          result = e;
        }
        if (result === undefined) {
          if (!reader.isPaused) {
            log.info('a paused worker started again', {
              queue: this.name,
              driver: this.tech,
              name: reader.endpoint.target,
            });
          }
          return;
        }
        if (isStopped()) {
          return;
        }
        log.warn('a paused worker could not start again; trying later', result, {
          queue: this.name,
          driver: this.tech,
          name: reader.endpoint.target,
          failures,
        });
      }
    })().finally(() => {
      if (reader.resuming === controller) {
        reader.resuming = undefined;
      }
    });
  }

  /** Whether a worker still runs and is not paused; read anew after an await. */
  private _queueIsWanted(reader: QueueReader): boolean {
    return this._queueReaders.has(reader) && !reader.isPaused;
  }

  /** Reports the new state of a worker. */
  private _queueTellPaused(
    reader: QueueReader,
    command: MessagingReaderCommand,
    isPaused: boolean,
  ): void {
    const change = {
      ...(command.reason === undefined ? {} : { reason: command.reason }),
      ...(command.by === undefined ? {} : { by: command.by }),
    };
    if (isPaused) {
      messagingHookTool.paused(queueHooks, reader.endpoint, change);
    } else {
      messagingHookTool.resumed(queueHooks, reader.endpoint, change);
    }
  }

  /** Asks the server for an answer. */
  protected abstract sendPing(): Promise<void>;
  /** Adds jobs to a queue and answers their ids, in the same order. */
  protected abstract enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]>;
  /** Reads a job, or `undefined` when there is none. */
  protected abstract readJob(queue: string, id: string): Promise<JobInfo | undefined>;
  /** Starts a worker. */
  protected abstract work(options: WireProcessOptions): Promise<WireProcessor>;
  /** Closes the connection; workers are stopped already. */
  protected abstract disconnect(signal?: AbortSignal): Promise<void>;

  /**
   * The client of the driver's library while the connection is open.
   * @throws {DeveloperError} `leyyo.queue.not-open` before it is open; `tech` names the system in
   * the message (`The SQS queue works once it is connected`).
   */
  protected assertOpen<T>(client: T | undefined, tech: string): T {
    if (client === undefined) {
      throw new DeveloperError(
        'leyyo.queue.not-open',
        `The ${tech} queue works once it is connected`,
        {
          connection: this.name,
          driver: this.tech,
          hint: `The ${tech} client exists only while the connection is open: QueueHost opens it at bootstrap for a connection with workers or an eager one, else its first add does; it closes at shutdown.`,
          fix: 'Await connect() before reading .native, read it after an add, or open the connection at start with .configure({ eager: true }) (QUEUE_EAGER=true).',
        },
      );
    }
    return client;
  }

  /**
   * The error class of an error of the library: `QueueAuthenticationError` for refused
   * credentials or grants, `QueueQuotaError` (429) for a call the server throttled or a quota it
   * reached, `QueueTimeoutError` (504) for a call that ran out of time (`dsr.10.2`). `undefined`
   * (and a driver without it) is `QueueUnavailableError`, the only class that marks an optional
   * connection down (`dsr.10.1`).
   */
  protected errorClassOf?(e: unknown): QueueErrorClass | undefined;

  /**
   * The error of the connection for an error of `op`: an error of the org stays as it is, any other
   * becomes the class of `errorClassOf`, with the error as its cause.
   */
  protected mapError(e: unknown, op: string, params: Record<string, unknown> = {}): BaseError {
    if (e instanceof BaseError) {
      const foreign = this._queueForeignClassOf(e);
      return foreign === undefined
        ? e
        : foreign.from(e, { ...params, connection: this.name, driver: this.tech, op });
    }
    const cls = this.errorClassOf?.(e) ?? QueueUnavailableError;
    return cls.from(e, { ...params, connection: this.name, driver: this.tech, op });
  }

  /**
   * The class of the queue for an error of another area's connection that the driver runs on
   * (`SqlUnavailableError` of the database of pg-boss): unavailable, busy, timed out or (by the
   * driver's `errorClassOf`) refused credentials, so the error names this queue connection and its
   * cause the other one; `undefined` for an error of the queue's own, a developer error and any
   * other, which stay as they are.
   */
  private _queueForeignClassOf(e: BaseError): QueueErrorClass | undefined {
    if (
      e instanceof QueueUnavailableError ||
      e instanceof QueueWorkerStoppedError ||
      e instanceof QueueTimeoutError ||
      e instanceof QueueQuotaError ||
      e instanceof QueueAuthenticationError ||
      e instanceof DeveloperError
    ) {
      return undefined;
    }
    const own = this.errorClassOf?.(e);
    if (own !== undefined) {
      return own;
    }
    if (e instanceof GatewayTimeoutError) {
      return QueueTimeoutError;
    }
    if (e instanceof TooManyRequestsError) {
      return QueueQuotaError;
    }
    return e instanceof ServiceUnavailableError ? QueueUnavailableError : undefined;
  }

  /** Adds the jobs of a flow; a driver with `hasFlows` overrides it. */
  protected enqueueFlow(jobs: readonly WireFlowJob[]): Promise<Record<string, string>> {
    return Promise.reject(this._queueUnsupported('flows', { jobs: jobs.length }));
  }

  /** A page of failed jobs and their total; a driver with `hasFailedJobs` overrides it. */
  protected findFailedJobs(
    queue: string,
    limit: number,
    offset: number,
  ): Promise<{ readonly items: readonly FailedJob[]; readonly total: number }> {
    return Promise.reject(
      this._queueUnsupported('failed-jobs', { queueName: queue, limit, offset }),
    );
  }

  /** Tries failed jobs again; a driver with `hasFailedJobs` overrides it. */
  protected retryFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    return Promise.reject(
      this._queueUnsupported('failed-jobs', { queueName: queue, jobs: ids.length }),
    );
  }

  /**
   * Removes a job that waits, is delayed or waits for a retry, and answers whether it did; a job
   * that runs or ended, or an unknown id, is left and answers `false`. A driver with `hasCancel`
   * overrides it.
   */
  protected cancelJob(queue: string, id: string): Promise<boolean> {
    return Promise.reject(this._queueUnsupported('cancel', { queueName: queue, id }));
  }

  /** Removes failed jobs; a driver with `hasFailedJobs` overrides it. */
  protected removeFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    return Promise.reject(
      this._queueUnsupported('failed-jobs', { queueName: queue, jobs: ids.length }),
    );
  }

  private _queueWire<D>(input: AddInput<D>): WireJob {
    const own = input.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.includes(name.toLowerCase())) {
        throw new DeveloperError(
          'leyyo.queue.reserved-header',
          'The connection writes this header',
          {
            header: name,
            hint: `The connection writes ${RESERVED_HEADERS.join(', ')} itself, so every worker reads them the same way.`,
            fix: 'Remove the header from headers; give the version with dataVersion and the deadline with deadline, and the correlation id travels on its own from the calling context.',
          },
        );
      }
    }
    const defaults = this.resolved();
    this._queueCheckCount('delayMs', input.delayMs);
    this._queueCheckDelay('delayMs', input.delayMs);
    this._queueCheckDelay('debounceMs', input.debounceMs);
    this._queueCheckCount('retries', input.retries);
    this._queueCheckCount('retryDelayMs', input.retryDelayMs);
    this._queueCheckCount('priority', input.priority, MAX_PRIORITY);
    if (input.key !== undefined && (input.key.length === 0 || input.key.length > MAX_KEY_LENGTH)) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        `A key is from 1 to ${String(MAX_KEY_LENGTH)} characters`,
        {
          option: 'key',
          length: input.key.length,
          hint: `A unique key holds a job until it is finished; it is 1 to ${String(MAX_KEY_LENGTH)} characters.`,
          fix: 'Give a short non-empty key, e.g. `welcome-${userId}`, or a hash of a long one.',
        },
      );
    }
    this._queueCheckDebounce(input);
    if (input.throttleMs !== undefined) {
      this._queueCheckCount('throttleMs', input.throttleMs);
      if (!this.hasKeyWindows) {
        throw this._queueUnsupported('key-windows', { option: 'throttleMs' });
      }
      if (input.key === undefined || input.throttleMs < 1) {
        throw new DeveloperError(
          'leyyo.queue.invalid-options',
          'A throttle needs a key and a window',
          {
            option: 'throttleMs',
            hint: 'A throttle holds the key of a job for a while; without a key there is nothing to hold.',
            fix: 'Give the key with it: add(queue, { data, key: `digest-${userId}`, throttleMs: 60_000 }).',
          },
        );
      }
    }
    if (!this.hasUniqueKey && input.key !== undefined) {
      throw new DeveloperError(
        'leyyo.queue.no-unique-key',
        `The ${this.tech} driver keeps no unique keys`,
        {
          connection: this.name,
          driver: this.tech,
          hint: `The ${this.tech} system keeps no unique keys (hasUniqueKey is false), so a key would not stop a second job.`,
          fix: 'Leave key out on this driver and make the handler idempotent, or use a driver with unique keys (check hasUniqueKey).',
        },
      );
    }
    if (input.group !== undefined) {
      if (!this.hasGroups) {
        throw this._queueUnsupported('groups', { option: 'group' });
      }
      if (input.group.length === 0 || input.group.length > MAX_KEY_LENGTH) {
        throw new DeveloperError(
          'leyyo.queue.invalid-options',
          `A group is from 1 to ${String(MAX_KEY_LENGTH)} characters`,
          {
            option: 'group',
            hint: 'A group names the jobs a worker limits together (a tenant, a customer).',
            fix: 'Give a short non-empty group, e.g. the tenant id.',
          },
        );
      }
    }
    if (!this.hasPriority && (input.priority ?? 0) > 0) {
      throw new DeveloperError(
        'leyyo.queue.no-priority',
        `The ${this.tech} driver takes jobs in the order they come`,
        {
          connection: this.name,
          driver: this.tech,
          priority: input.priority,
          hint: `The ${this.tech} system takes jobs in the order they come (hasPriority is false); a priority would be ignored.`,
          fix: 'Leave priority out (or 0) on this driver, add urgent jobs to a queue of their own, or use a driver with priorities (check hasPriority).',
        },
      );
    }
    const headers: Record<string, string> = {
      ...own,
      'content-type': 'application/json',
      'data-version': String(this._queueDataVersion(input.dataVersion)),
    };
    correlation.toEvent(headers);
    propagation.toHeaders(headers);
    if (input.deadline !== undefined) {
      // The time given for this job, never the deadline of the call that adds it (server-441).
      callDeadline.toMessage(headers, input.deadline);
    }
    return {
      value: JSON.stringify(input.data),
      headers,
      delayMs: input.delayMs ?? 0,
      priority: input.priority ?? 0,
      retries: input.retries ?? defaults.retries ?? 3,
      retryDelayMs: input.retryDelayMs ?? defaults.retryDelayMs ?? 1000,
      isBackoff: input.isBackoff ?? defaults.isBackoff ?? false,
      ...(input.key === undefined ? {} : { key: input.key }),
      ...(input.throttleMs === undefined ? {} : { throttleMs: input.throttleMs }),
      ...(input.debounceMs === undefined ? {} : { debounceMs: input.debounceMs }),
      ...(input.group === undefined ? {} : { group: input.group }),
    };
  }

  /**
   * The data version of a job to add: 1 when missing.
   * @throws {DeveloperError} `leyyo.queue.invalid-data-version` for one that is not a positive
   * integer.
   */
  private _queueDataVersion(dataVersion: number | undefined): number {
    const version = dataVersion ?? 1;
    if (!Number.isSafeInteger(version) || version < 1) {
      throw new DeveloperError(
        'leyyo.queue.invalid-data-version',
        'A data version is a positive integer',
        {
          connection: this.name,
          driver: this.tech,
          dataVersion: version,
          hint: 'The data version tells workers which shape the payload has; it starts at 1 and grows with each breaking change. Workers fail a job with another one.',
          fix: 'Give a whole number of 1 or more: add(queue, { data, dataVersion: 2 }), or leave it out for 1.',
        },
      );
    }
    return version;
  }

  /**
   * Checks a debounce: on a driver that has one, with a key, a wait of at least 1 ms, and neither a
   * throttle nor a delay.
   * @throws {DeveloperError} `leyyo.queue.no-debounce`, `leyyo.queue.debounce-without-key`,
   * `leyyo.queue.debounce-with-throttle`, `leyyo.queue.invalid-options`.
   */
  private _queueCheckDebounce<D>(input: AddInput<D>): void {
    if (input.debounceMs === undefined) {
      return;
    }
    this._queueCheckCount('debounceMs', input.debounceMs);
    if (!this.hasDebounce) {
      throw this._queueUnsupported('debounce', { option: 'debounceMs' });
    }
    if (input.key === undefined) {
      throw new DeveloperError('leyyo.queue.debounce-without-key', 'A debounce needs a key', {
        option: 'debounceMs',
        hint: 'A debounce collects the adds of one key into one job; without a key there is nothing to collect.',
        fix: 'Give the key with it: add(queue, { data, key: `reindex-${productId}`, debounceMs: 5_000 }).',
      });
    }
    if (input.throttleMs !== undefined) {
      throw new DeveloperError(
        'leyyo.queue.debounce-with-throttle',
        'A key is either throttled or debounced',
        {
          option: 'debounceMs',
          hint: 'A throttle keeps the first add of a window and drops the rest; a debounce keeps the last add and moves the job later. Both on one add contradict each other.',
          fix: 'Leave throttleMs out to run once after the adds stop, or debounceMs out to run once per window from the first add.',
        },
      );
    }
    if (input.debounceMs < 1 || (input.delayMs ?? 0) > 0) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        'A debounce waits at least 1 ms, and no delay with it',
        {
          option: input.debounceMs < 1 ? 'debounceMs' : 'delayMs',
          hint: 'A debounced job waits debounceMs after the last add of its key; that wait is its delay.',
          fix: 'Give debounceMs of 1 or more and leave delayMs out.',
        },
      );
    }
  }

  /**
   * Runs a try of a job and measures it. A job past its deadline (`Deadline`) is not run: it fails
   * for good (`_queueExpire`). A job with an `event-id` claims its event first
   * (`eventLedger`): one whose event was finished or is held by another job is dropped and
   * answered as done; the event is marked finished once the handler succeeded (outbox-65).
   */
  private async _queueHandle<D>(
    queue: string,
    wire: WireReceived,
    handler: (job: Job<D>) => Promise<void>,
    signals: QueueTurnSignals,
  ): Promise<JobOutcome> {
    const expired = await this._queueExpire(queue, wire);
    if (expired !== undefined) {
      // No handler ran, so no try is counted, and the event of the job is not claimed.
      return expired;
    }
    const startedAt = performance.now();
    const eventId = this._queueEventIdOf(wire);
    let outcome: JobOutcome | undefined;
    if (eventId !== undefined) {
      outcome = await this._queueClaimEvent(queue, wire, eventId);
      if (outcome?.isOk === true) {
        // A second copy: no handler ran, so no try is counted.
        return outcome;
      }
    }
    outcome ??= await this._queueRunJob(queue, wire, handler, signals);
    if (eventId !== undefined && outcome.isOk) {
      await this._queueFinishEvent(queue, wire, eventId);
    }
    queueMetrics.processed(
      this.name,
      queue,
      this._queueResultOf(outcome, wire),
      (performance.now() - startedAt) / 1000,
    );
    return outcome;
  }

  /**
   * Fails a job taken after its deadline (the `Deadline` header `add` wrote from `deadline`) for
   * good, without running it: `undefined` for a job without one, with one that cannot be read, or
   * in time. The header is read in a context of its own, so the context of whoever delivers the job
   * (a request that pushes it) gets no deadline from it.
   */
  private async _queueExpire(queue: string, wire: WireReceived): Promise<JobOutcome | undefined> {
    const deadline = headerAliases.find(wire.headers, callDeadline.messageHeader);
    if (deadline === undefined) {
      return undefined;
    }
    const leftMs = asl.run('queue', () => callDeadline.fromMessage(wire.headers));
    if (leftMs !== 0) {
      return undefined;
    }
    await this._queueInJob(queue, wire, 'settle', () => {
      log.warn('a job past its deadline is not run and fails', {
        driver: this.tech,
        queue,
        jobId: wire.id,
        attempt: wire.attempt,
        deadline: deadline.slice(0, 32),
      });
      return Promise.resolve();
    });
    queueMetrics.expired(this.name, queue);
    return {
      isOk: false,
      error: new QueueJobExpiredError({
        connection: this.name,
        driver: this.tech,
        name: queue,
        deadline: deadline.slice(0, 32),
      }),
      isFinal: true,
    };
  }

  /**
   * The context of a job and a span under the trace it carries (`traceparent`): `process` for the
   * handler, whose span is its child; `settle` for the lines written after it ended (a failure, a
   * stop) or instead of it, so they carry the trace too (broker-329, broker-347). The deadline of
   * the job, when it has one, is the deadline of the call.
   */
  private _queueInJob(
    queue: string,
    wire: WireReceived,
    operation: 'process' | 'settle',
    work: () => Promise<void>,
  ): Promise<void> {
    const correlationId = correlation.fromEvent(wire.headers);
    // The connection's own setting, or `undefined` to leave it to `PROPAGATION_TRUSTED_KINDS`.
    const trusted = this.resolved().isBaggageTrusted;
    return asl.run(
      'queue',
      () => {
        messaging.setAll({
          system: this.tech,
          destination: queue,
          messageId: wire.id,
          attempt: wire.attempt,
        });
        callHandler.set('source', queue);
        propagation.fromInbound(wire.headers, { trusted });
        callDeadline.fromMessage(wire.headers);
        wire.writeCallFields?.();
        return this._traced(`${operation} ${queue}`, work);
      },
      correlationId === undefined ? {} : { correlationId },
    );
  }

  /**
   * Where the connection remembers the events its workers ran (`EventLedger`): in the memory of
   * the process unless the driver keeps them on its server (BullMQ, pg-boss override it). Called
   * once per job that carries an `event-id`; the memory ledger is one per connection.
   */
  protected eventLedger(): EventLedger {
    this._queueMemoryLedger ??= createMemoryEventLedger();
    return this._queueMemoryLedger;
  }

  /** How long a finished event is remembered (`eventWindowMs`); 0 when it is off. */
  protected eventWindowMs(): number {
    return this.resolved().eventWindowMs ?? DEFAULT_EVENT_WINDOW_MS;
  }

  /** The `event-id` of a job when the ledger is on, else `undefined`. */
  private _queueEventIdOf(wire: WireReceived): string | undefined {
    const eventId = wire.headers[OUTBOX_EVENT_ID_HEADER];
    return eventId === undefined || eventId === '' || this.eventWindowMs() === 0
      ? undefined
      : eventId;
  }

  /**
   * Claims the event of a job for the longest a try runs (`jobTimeoutMs` and `jobGraceMs`).
   * Answers `undefined` when the job runs, a done outcome when it is dropped, and a failed one
   * (tried again) when the ledger could not be asked: running it then could run it twice.
   */
  private async _queueClaimEvent(
    queue: string,
    wire: WireReceived,
    eventId: string,
  ): Promise<JobOutcome | undefined> {
    const holdMs = this.jobTimeoutMs() + this.jobGraceMs();
    let isClaimed: boolean;
    try {
      isClaimed = await this._queueLedgerCall('claimEvent', (ledger) =>
        ledger.claim(queue, eventId, wire.id, holdMs),
      );
    } catch (e) {
      log.error('the event of a job could not be claimed; the try fails', e, {
        driver: this.tech,
        queue,
        jobId: wire.id,
        eventId,
        attempt: wire.attempt,
      });
      return { isOk: false, error: e, isFinal: false };
    }
    if (isClaimed) {
      return undefined;
    }
    log.info('a job whose event was finished or runs in another job is dropped', {
      driver: this.tech,
      queue,
      jobId: wire.id,
      eventId,
    });
    queueMetrics.duplicate(this.name, queue);
    return { isOk: true };
  }

  /**
   * Marks the event of a job finished after its handler succeeded. A failure is logged and the
   * job stays done: it ran, and a later copy may run again (delivery is at least once).
   */
  private async _queueFinishEvent(
    queue: string,
    wire: WireReceived,
    eventId: string,
  ): Promise<void> {
    const windowMs = this.eventWindowMs();
    try {
      await this._queueLedgerCall('finishEvent', (ledger) =>
        ledger.finish(queue, eventId, windowMs),
      );
    } catch (e) {
      log.warn('the event of a finished job could not be kept; a second copy may run', e, {
        driver: this.tech,
        queue,
        jobId: wire.id,
        eventId,
      });
    }
  }

  /** A call of the ledger: the memory one at once, one on the server as a call of the connection. */
  private _queueLedgerCall<T>(op: string, call: (ledger: EventLedger) => Promise<T>): Promise<T> {
    const ledger = this.eventLedger();
    return ledger === this._queueMemoryLedger
      ? call(ledger)
      : this._queueRun(op, () => call(ledger));
  }

  /** How a try ended for the metrics: a failure with a try left is `retried`. */
  private _queueResultOf(outcome: JobOutcome, wire: WireReceived): JobResult {
    if (outcome.isOk) {
      return 'completed';
    }
    return outcome.isFinal || wire.attempt > wire.retries ? 'failed' : 'retried';
  }

  /** Runs the handler in an `event` context; a failure is logged and handed back to the driver. */
  private async _queueRunJob<D>(
    queue: string,
    wire: WireReceived,
    handler: (job: Job<D>) => Promise<void>,
    signals: QueueTurnSignals,
  ): Promise<JobOutcome> {
    const version = wire.headers['data-version'];
    const dataVersion = version === undefined ? 1 : Number(version);
    if (
      version !== undefined &&
      (!/^[1-9][0-9]*$/.test(version) || !Number.isSafeInteger(dataVersion))
    ) {
      // No try reads it better: it fails for good, never with a NaN version to the handler.
      log.error('a job with an invalid data-version fails', {
        driver: this.tech,
        queue,
        jobId: wire.id,
        dataVersion: version.slice(0, 32),
      });
      return {
        isOk: false,
        error: new QueueJobInvalidError({
          connection: this.name,
          driver: this.tech,
          name: queue,
          reason: 'data-version',
        }),
        isFinal: true,
      };
    }
    let data: D;
    try {
      data = JSON.parse(wire.value) as D;
    } catch (e) {
      // The native message of a parse error quotes the payload; only its name and the size go out.
      log.error('a job is not JSON', {
        driver: this.tech,
        queue,
        jobId: wire.id,
        error: e instanceof Error ? e.name : typeof e,
        sizeBytes: Buffer.byteLength(wire.value),
      });
      return { isOk: false, error: e, isFinal: true };
    }
    const job: Omit<Job<D>, 'signal'> = {
      queue,
      id: wire.id,
      data,
      dataVersion,
      headers: wire.headers,
      attempt: wire.attempt,
      progress: (percent) => this._queueProgress(wire, percent),
    };
    const timeoutMs = this.jobTimeoutMs();
    const graceMs = this.jobGraceMs();
    // A timed-out try that did not end within its grace: it still runs.
    let overrun: Promise<void> | undefined;
    const inJob = (operation: 'process' | 'settle', work: () => Promise<void>): Promise<void> =>
      this._queueInJob(queue, wire, operation, work);
    const write = (line: () => void): Promise<void> =>
      inJob('settle', () => {
        line();
        return Promise.resolve();
      });
    try {
      await inJob('process', () =>
        this._queueTimed(
          (signal, call) => {
            // What the handler's outgoing calls take when given no signal of their own.
            callSignal.set(call);
            return handler({ ...job, signal });
          },
          timeoutMs,
          graceMs,
          (running) => {
            // It holds its slot until it ends, or until the worker stops.
            overrun = untilEndedOrAborted(running, signals.stopping);
          },
          {
            lease: wire.leaseLost,
            isLeaseStopped: () => wire.isLeaseStopped?.() === true,
            halt: signals.halt,
          },
        ),
      );
      return { isOk: true };
    } catch (e) {
      const isFinal = this._isFinal(e);
      if (e instanceof QueueWorkerStoppedError) {
        // Not a fault of the job: it is tried again while tries are left.
        await write(() => {
          log.warn('a job was stopped with its worker', {
            driver: this.tech,
            queue,
            jobId: wire.id,
            attempt: wire.attempt,
            isRunning: overrun !== undefined,
          });
        });
        return { isOk: false, error: e, isFinal, ...(overrun === undefined ? {} : { overrun }) };
      }
      if (overrun !== undefined) {
        await write(() => {
          log.error(
            'a timed-out job did not end within its grace; it is given back while its handler still runs',
            e,
            { driver: this.tech, queue, jobId: wire.id, attempt: wire.attempt, timeoutMs, graceMs },
          );
        });
        return { isOk: false, error: e, isFinal, overrun };
      }
      // The last try says so, so the log shows when a job was given up (nvl-t609).
      const isGivenUp = isFinal || wire.attempt > wire.retries;
      await write(() => {
        log.error(isGivenUp ? 'a job failed and is not tried again' : 'a job failed', e, {
          driver: this.tech,
          queue,
          jobId: wire.id,
          attempt: wire.attempt,
          retries: wire.retries,
          isFinal: isGivenUp,
        });
      });
      return { isOk: false, error: e, isFinal };
    }
  }

  /**
   * Whether trying a job again cannot change how it fails (queue-276): data that breaks its type
   * (`ValidationError`) and an error of a client status (4xx: a rejected address, a missing
   * record, a refused caller), except those that may pass later: 408 (timeout), 409 (a conflict
   * that a fresh read resolves), 423 (locked), 425 (too early) and 429 (too many requests).
   */
  private _isFinal(e: unknown): boolean {
    if (e instanceof ValidationError) {
      return true;
    }
    const status = e instanceof BaseError ? e.params['$status'] : undefined;
    return (
      typeof status === 'number' &&
      status >= 400 &&
      status < 500 &&
      !RETRYABLE_CLIENT_STATUSES.includes(status)
    );
  }

  private async _queueProgress(wire: WireReceived, percent: number): Promise<void> {
    if (wire.setProgress === undefined) {
      throw new DeveloperError(
        'leyyo.queue.no-progress',
        `The ${this.tech} driver keeps no progress`,
        {
          connection: this.name,
          driver: this.tech,
          hint: `The ${this.tech} system keeps no progress of a job (hasProgress is false).`,
          fix: 'Call job.progress(...) only when the connection has hasProgress, or log the progress instead.',
        },
      );
    }
    if (!Number.isFinite(percent) || percent < 0 || percent > 100) {
      throw new DeveloperError('leyyo.queue.invalid-progress', 'A progress is from 0 to 100', {
        percent,
        hint: 'A progress is the percentage of the job that is done.',
        fix: 'Pass a number from 0 to 100: await job.progress(Math.round((done / total) * 100)).',
      });
    }
    await this._queueRun('progress', () => wire.setProgress?.(percent) ?? Promise.resolve());
  }

  /** @throws {DeveloperError} `leyyo.queue.invalid-options` for wrong retry options. */
  private _queueCheckOptions(options: O): void {
    this._queueCheckCount('retries', options.retries);
    this._queueCheckCount('retryDelayMs', options.retryDelayMs);
    const graceMs = options.jobGraceMs;
    if (
      graceMs !== undefined &&
      (!Number.isSafeInteger(graceMs) || graceMs < 0 || graceMs > MAX_JOB_GRACE_MS)
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        `jobGraceMs is an integer from 0 to ${String(MAX_JOB_GRACE_MS)}`,
        {
          option: 'jobGraceMs',
          value: graceMs,
          hint: 'jobGraceMs is how long a worker keeps a timed-out job for its handler to end, in whole milliseconds: at most an hour.',
          fix: `Give jobGraceMs a whole number from 0 to ${String(MAX_JOB_GRACE_MS)}, e.g. .configure({ ..., jobGraceMs: 60000 }), or leave it out for 5 % of jobTimeoutMs.`,
        },
      );
    }
    this._queueCheckCount('callTimeoutMs', options.callTimeoutMs, MAX_CALL_TIMEOUT_MS);
    this._queueCheckCount('eventWindowMs', options.eventWindowMs, MAX_EVENT_WINDOW_MS);
    const maxQueues = options.maxQueues;
    if (
      maxQueues !== undefined &&
      (!Number.isSafeInteger(maxQueues) || maxQueues < 1 || maxQueues > MAX_MAX_QUEUES)
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        `maxQueues is an integer from 1 to ${String(MAX_MAX_QUEUES)}`,
        {
          option: 'maxQueues',
          value: maxQueues,
          hint: 'maxQueues bounds what a connection keeps per queue (markers, clients, lookups); at least one.',
          fix: 'Give maxQueues a whole number of 1 or more, e.g. .configure({ ..., maxQueues: 5000 }), or leave it out for 1000.',
        },
      );
    }
    const timeoutMs = options.jobTimeoutMs;
    if (
      timeoutMs !== undefined &&
      (!Number.isSafeInteger(timeoutMs) ||
        timeoutMs < MIN_JOB_TIMEOUT_MS ||
        timeoutMs > MAX_JOB_TIMEOUT_MS)
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        `jobTimeoutMs is an integer from ${String(MIN_JOB_TIMEOUT_MS)} to ${String(MAX_JOB_TIMEOUT_MS)}`,
        {
          option: 'jobTimeoutMs',
          value: timeoutMs,
          hint: 'jobTimeoutMs is how long one try of a job may run, in whole milliseconds: at least a second, at most a day.',
          fix: 'Give jobTimeoutMs a whole number from 1000 to 86400000, e.g. .configure({ ..., jobTimeoutMs: 600000 }), or leave it out for 15 minutes.',
        },
      );
    }
  }

  /**
   * What a failed job keeps of its error (`FailedJob.reason`), as the answers name it: an error
   * class of Leyyo by `contractNames.nameOf` of `@leyyo/core` (its FQN,
   * `leyyo.queue.QueueTimeoutError`, else its class name with the warning
   * `leyyo.core.fqn.missing`), a revived error by the name it came with, a native one by its FQN or
   * its name (`Error`); `typeof` for a thrown value that is not an error. Never its message or
   * stack, which may hold the job's data.
   */
  protected failedReasonOf(error: unknown): string {
    if (!(error instanceof Error)) {
      return typeof error;
    }
    if (error.name !== error.constructor.name) {
      return error.name;
    }
    return error instanceof BaseError
      ? contractNames.nameOf(error.constructor as AnyClass)
      : (getFqn(error.constructor) ?? error.name);
  }

  /** How long one try of a job may run (`jobTimeoutMs`). */
  protected jobTimeoutMs(): number {
    return this.resolved().jobTimeoutMs ?? DEFAULT_JOB_TIMEOUT_MS;
  }

  /**
   * How long a worker keeps a timed-out job for its handler to end (`jobGraceMs`): 5 % of the
   * timeout by default, at least a second, as in every messaging area of Leyyo.
   */
  protected jobGraceMs(): number {
    return this.resolved().jobGraceMs ?? timeLimits.graceOf(this.jobTimeoutMs());
  }

  /**
   * Runs `work` in a span of the running context, the child of the trace read from the job's
   * headers; ended with the error `work` failed with. Without a tracer it only runs `work`.
   */
  private async _traced<T>(name: string, work: () => Promise<T>): Promise<T> {
    const span = tracing.start(name);
    if (span === undefined) {
      return work();
    }
    try {
      const result = await span.within(work);
      tracing.end(span);
      return result;
    } catch (e) {
      tracing.end(span, BaseError.cast(e));
      throw e;
    }
  }

  /**
   * Runs a try with a signal of its own. A try that runs longer than `timeoutMs` fails with
   * `HandlerTimeoutError`: its signal is aborted with it, and the failure is answered once the
   * handler ended or `graceMs` passed, so the driver keeps the job meanwhile. A handler still
   * running then is given to `onOverrun`. A lease the driver lost (`lease`) ends the wait the same
   * way, with its reason: the job is another worker's now, so this try must stop (fencing). A
   * worker that stops (`halt`) aborts the signal with its reason too; a handler that ends within
   * its grace then answers as it ended, one still running fails the try.
   *
   * `work` gets a second signal, `call`, for the handler's outgoing calls: aborted with the same
   * error at the timeout and for a lost lease, never because the worker stops, so a deploy cuts no
   * request in flight (a payment). Nothing reaches it once the handler ended.
   */
  private async _queueTimed(
    work: (signal: AbortSignal, call: AbortSignal) => Promise<void>,
    timeoutMs: number,
    graceMs: number,
    onOverrun: (running: Promise<void>) => void,
    ends: QueueTryEnds,
  ): Promise<void> {
    const { lease, halt } = ends;
    const startedAt = performance.now();
    const controller = new AbortController();
    const call = new AbortController();
    // A handler that throws at once fails like one that rejects.
    const running = Promise.resolve().then(() => work(controller.signal, call.signal));
    const state = { isSettled: false };
    const settled = (): void => {
      state.isSettled = true;
    };
    running.then(settled, settled);
    const signals = [lease, halt].filter((i) => i !== undefined);
    let onEnd: (() => void) | undefined;
    const cut = new Promise<void>((resolve) => {
      if (signals.length === 0) {
        return;
      }
      const listener = (): void => {
        resolve();
      };
      onEnd = listener;
      if (signals.some((i) => i.aborted)) {
        resolve();
      } else {
        signals.forEach((i) => {
          i.addEventListener('abort', listener, { once: true });
        });
      }
    });
    let isTimedOut: boolean;
    try {
      isTimedOut = await timeLimits.outlasts(Promise.race([running, cut]), timeoutMs);
    } finally {
      if (onEnd !== undefined) {
        const listener = onEnd;
        signals.forEach((i) => {
          i.removeEventListener('abort', listener);
        });
      }
    }
    const isLost = lease?.aborted === true && !state.isSettled;
    const isHalted = !isLost && halt.aborted && !state.isSettled;
    if (!isTimedOut && !isLost && !isHalted) {
      // Ended in time: its result, or its failure.
      return running;
    }
    // A halt is aborted with its QueueWorkerStoppedError only (`_queueHalt`).
    const error: unknown = isLost
      ? this._queueLeaseError(lease)
      : isHalted
        ? halt.reason
        : new HandlerTimeoutError({ timeoutMs });
    if (isHalted || (isLost && ends.isLeaseStopped())) {
      const leftMs = timeoutMs - (performance.now() - startedAt);
      this._queueCutLater(running, call, ends, { leftMs, timeoutMs });
    } else {
      call.abort(error);
    }
    controller.abort(error);
    const ended = running.then(
      () => undefined,
      () => undefined,
    );
    if (await timeLimits.outlasts(ended, graceMs)) {
      onOverrun(ended);
      throw error;
    }
    if (isHalted) {
      // Ended within its grace once told: its own result, or its failure.
      return running;
    }
    throw error;
  }

  /** The error a lost lease ends a try with: the driver's own, when it gave one. */
  private _queueLeaseError(lease: AbortSignal): unknown {
    const reason: unknown = lease.reason;
    return reason instanceof Error
      ? reason
      : new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'lease' });
  }

  /**
   * Keeps the outgoing calls of a handler that runs on after its worker stopped: they still end when
   * the time of the job is up or its lease is lost, until the handler ended.
   */
  private _queueCutLater(
    running: Promise<void>,
    call: AbortController,
    ends: QueueTryEnds,
    limit: { readonly leftMs: number; readonly timeoutMs: number },
  ): void {
    const { lease } = ends;
    const onLost = (): void => {
      if (lease !== undefined && !ends.isLeaseStopped()) {
        call.abort(this._queueLeaseError(lease));
      }
    };
    // Never keeps a process alive that is about to end.
    const timer = setTimeout(
      () => {
        call.abort(new HandlerTimeoutError({ timeoutMs: limit.timeoutMs }));
      },
      Math.max(0, limit.leftMs),
    ).unref();
    lease?.addEventListener('abort', onLost, { once: true });
    const release = (): void => {
      clearTimeout(timer);
      lease?.removeEventListener('abort', onLost);
    };
    running.then(release, release);
  }

  /** @throws {DeveloperError} `leyyo.queue.invalid-options` for a value that is not a count. */
  private _queueCheckCount(option: string, value: number | undefined, max?: number): void {
    if (
      value !== undefined &&
      (!Number.isSafeInteger(value) || value < 0 || (max !== undefined && value > max))
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        max === undefined
          ? `${option} is a non-negative integer`
          : `${option} is an integer from 0 to ${String(max)}`,
        {
          option,
          value,
          hint:
            max === undefined
              ? `${option} counts tries or milliseconds, so it is a whole number, never negative.`
              : `${option} is a whole number from 0 to ${String(max)}; higher goes first.`,
          fix: `Give ${option} a whole number${max === undefined ? ' of at least 0' : ` from 0 to ${String(max)}`} (e.g. Math.round(value)) in the job or in .configure(...), or leave it out for the default.`,
        },
      );
    }
  }

  /**
   * Refuses a wait longer than the driver keeps (`maxDelayMs`).
   * @throws {DeveloperError} `leyyo.queue.delay-too-long`.
   */
  private _queueCheckDelay(option: 'delayMs' | 'debounceMs', value: number | undefined): void {
    const max = this.maxDelayMs;
    if (value === undefined || max === undefined || value <= max) {
      return;
    }
    throw new DeveloperError(
      'leyyo.queue.delay-too-long',
      `The ${this.tech} driver keeps a job waiting at most ${String(max)} ms`,
      {
        connection: this.name,
        driver: this.tech,
        option,
        value,
        maxDelayMs: max,
        hint: `The ${this.tech} system keeps a job waiting at most ${String(max)} ms (maxDelayMs); a longer ${option} is refused rather than shortened. A queue is for short waits: a retry backoff, a debounce, a few minutes.`,
        fix: `Give ${option} up to ${String(max)} (check queue.maxDelayMs), or schedule the job with @leyyo/delayed (leyyo/delayed-mono: delayedJobs.schedule(Job, { runAt | delayMs })), which keeps long waits, times of day and jobs tied to records, and add it to the queue when it runs.`,
      },
    );
  }

  /** @throws {DeveloperError} `leyyo.queue.invalid-queue`. */
  private _queueCheckName(queue: string): void {
    if (!QUEUE.test(queue)) {
      throw new DeveloperError(
        'leyyo.queue.invalid-queue',
        'A queue is <domain>.<command> in kebab-case',
        {
          queue,
          hint: 'Queue names are <domain>.<command> in kebab-case, so every driver and system takes them alike.',
          fix: "Name the queue like 'emails.send-welcome': two or more kebab-case segments joined by dots.",
        },
      );
    }
  }

  /**
   * Runs a call of the connection: an optional connection known to be down fails at once (not the
   * ping, which tells whether it is back), the call ends within `callTimeoutMs` (`bounded`, with
   * `onLate` for what it makes later), and the result of the call tells its state (`connections`
   * of `@leyyo/core`).
   */
  private async _queueRun<T>(
    op: string,
    call: () => Promise<T>,
    onLate?: (value: T) => Promise<void> | void,
  ): Promise<T> {
    const connection = connections.find('queue', this.name);
    if (op !== 'ping') {
      connection?.assertUp();
    }
    try {
      // A connection left for its first use opens here; concurrent first calls share one open.
      if (connection !== undefined && !this.isConnected) {
        await connection.ensureOpen();
      }
      if (!this.isConnected) {
        throw new QueueUnavailableError({ connection: this.name, driver: this.tech, op });
      }
      const result = await this.bounded(op, call, onLate);
      connection?.report();
      return result;
    } catch (e) {
      const error = this.mapError(e, op);
      connection?.report(error);
      throw error;
    }
  }
}
