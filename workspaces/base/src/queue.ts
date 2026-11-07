import {
  asl,
  BaseError,
  correlation,
  DeveloperError,
  logger,
  messaging,
  propagation,
  ValidationError,
} from '@leyyo/core';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import type { JobState } from './job-state.ts';
import { queueMetrics, type JobResult } from './metrics.ts';

/** Leyyo options of a queue connection (`.queue(...)`), the same for every driver. */
export interface QueueOptions {
  /** How many times a failed job is tried again before it fails for good; 3 by default. */
  readonly retries?: number;
  /** The wait before the first new try, in milliseconds; 1000 by default. */
  readonly retryDelayMs?: number;
  /** Doubles the wait before each further try; off by default (the wait stays the same). */
  readonly isBackoff?: boolean;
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
   * Reports how far the job is, from 0 to 100; read back with `getJob`.
   * @throws {DeveloperError} `leyyo.queue.no-progress` on a driver without progress.
   */
  progress(percent: number): Promise<void>;
}

/** What `getJob` knows about a job. */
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
  readonly queue: string;
  /**
   * Runs for each job in an `event` context of its own, with the correlation id of the call that
   * added it. A rejection is a failed try: the job is tried again until its `retries` are used up,
   * except for a `ValidationError`, which fails it at once.
   */
  readonly handler: (job: Job<D>) => Promise<void>;
  /** How many jobs this process runs at once; 1 by default. */
  readonly concurrency?: number;
}

/** A running worker. */
export interface Processor {
  readonly queue: string;
  /** Takes no more jobs, then waits for the ones running. */
  stop(): Promise<void>;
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
}

/** A job as the driver takes it from the queue. */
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
}

/**
 * How a job ended: done, a failed try (tried again while tries are left), or a failure that no
 * try will fix (`isFinal`), which the driver fails at once.
 */
export type JobOutcome =
  | { readonly isOk: true }
  | { readonly isOk: false; readonly error: unknown; readonly isFinal: boolean };

/** What the driver needs to run a worker. */
export interface WireProcessOptions {
  readonly queue: string;
  readonly concurrency: number;
  /** Runs one job; never rejects. */
  readonly onJob: (job: WireReceived) => Promise<JobOutcome>;
}

/** A worker of the driver. */
export interface WireProcessor {
  /** Takes no more jobs, then waits for the ones running. */
  stop(): Promise<void>;
}

/** The highest priority of a job. */
export const MAX_PRIORITY = 1000;

/** The longest unique key of a job. */
export const MAX_KEY_LENGTH = 255;

/** Headers the connection writes itself. */
export const RESERVED_HEADERS: readonly string[] = Object.freeze([
  correlation.eventHeader,
  'data-version',
  'content-type',
]);

const NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*$/;
const SEGMENT = '[a-z0-9]+(-[a-z0-9]+)*';
const QUEUE = new RegExp(`^${SEGMENT}(\\.${SEGMENT})+$`);

const log = logger.named('leyyo.queue');

/**
 * A named connection to a job queue system: every job added is taken by one worker, tried again
 * when it fails and kept as `failed` after its last try. Drivers extend it and implement the
 * protected methods; the base checks names and options, writes the headers and runs every job in
 * a context of its own.
 */
export abstract class Queue<N = unknown> {
  /** The name of the connection, unique among the queue connections of the process. */
  readonly name: string;
  /** The driver, e.g. `bullmq`. */
  readonly tech: string;
  /** Whether a job can report its progress; `job.progress` throws on a driver without it. */
  readonly hasProgress: boolean = true;
  /** Whether waiting jobs are taken by their `priority`; a priority above 0 is refused without it. */
  readonly hasPriority: boolean = true;
  /** Whether the system can tell where a job is; `getJob` throws on a driver without it. */
  readonly hasJobState: boolean = true;
  /** Whether jobs may carry a unique `key`; a key is refused without it. */
  readonly hasUniqueKey: boolean = true;
  private readonly _queueOptions: Required<QueueOptions>;
  private readonly _queueProcessors = new Set<WireProcessor>();

  /**
   * Takes the driver, the name and the Leyyo options.
   * @throws {DeveloperError} `leyyo.queue.invalid-name`, `leyyo.queue.invalid-options`.
   */
  protected constructor(tech: string, name: string | undefined, options: QueueOptions = {}) {
    const given = name ?? 'default';
    if (!NAME.test(given)) {
      throw new DeveloperError(
        'leyyo.queue.invalid-name',
        'A queue connection name is kebab-case',
        {
          name: given,
        },
      );
    }
    this._queueCheckCount('retries', options.retries);
    this._queueCheckCount('retryDelayMs', options.retryDelayMs);
    this.tech = tech;
    this.name = given;
    this._queueOptions = {
      retries: options.retries ?? 3,
      retryDelayMs: options.retryDelayMs ?? 1000,
      isBackoff: options.isBackoff ?? false,
    };
  }

  /** The client of the driver's library, for what Leyyo does not offer. */
  abstract get native(): N;

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /** Opens the connection; the lifecycle calls it at bootstrap. */
  abstract connect(): Promise<void>;

  /** Stops the workers, waits for their running jobs, then closes the connection. */
  async close(): Promise<void> {
    const running = [...this._queueProcessors];
    this._queueProcessors.clear();
    await Promise.allSettled(running.map((p) => p.stop()));
    await this.disconnect();
  }

  /**
   * Asks the server for an answer; the health check of the connection.
   * @throws {QueueUnavailableError} When it does not answer.
   */
  async ping(): Promise<void> {
    await this._queueRun('ping', () => this.sendPing());
  }

  /**
   * Adds a job and answers its id.
   * @throws {DeveloperError} `leyyo.queue.invalid-queue`, `leyyo.queue.reserved-header`,
   * `leyyo.queue.invalid-options`, `leyyo.queue.no-priority` for a priority on a driver without
   * priorities, `leyyo.queue.no-unique-key` for a key on a driver without unique keys.
   * @throws {QueueUnavailableError} When the server does not take it.
   */
  async add<D>(queue: string, input: AddInput<D>): Promise<string> {
    const [id] = await this.addMany(queue, [input]);
    return id ?? '';
  }

  /** Adds jobs of one queue together and answers their ids, in the same order. */
  async addMany<D>(queue: string, inputs: readonly AddInput<D>[]): Promise<string[]> {
    this._queueCheckName(queue);
    if (inputs.length === 0) {
      return [];
    }
    const jobs = inputs.map((i) => this._queueWire(i));
    const ids = await this._queueRun('add', () => this.enqueue(queue, jobs));
    queueMetrics.added(this.name, queue, ids.length);
    return ids;
  }

  /**
   * What the queue knows about a job, or `undefined` when it has none (never added, or removed
   * after the time the system keeps finished jobs).
   * @throws {DeveloperError} `leyyo.queue.no-job-state` on a driver that cannot tell.
   */
  async getJob(queue: string, id: string): Promise<JobInfo | undefined> {
    this._queueCheckName(queue);
    if (!this.hasJobState) {
      throw new DeveloperError(
        'leyyo.queue.no-job-state',
        `The ${this.tech} driver cannot tell where a job is`,
        { queue: this.name },
      );
    }
    return this._queueRun('getJob', () => this.findJob(queue, id));
  }

  /**
   * Starts a worker of a queue in this process.
   * @throws {DeveloperError} `leyyo.queue.invalid-queue`, `leyyo.queue.invalid-options`.
   * @throws {QueueUnavailableError} When the server does not take it.
   */
  async process<D>(options: ProcessOptions<D>): Promise<Processor> {
    this._queueCheckName(options.queue);
    const concurrency = options.concurrency ?? 1;
    if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
      throw new DeveloperError('leyyo.queue.invalid-options', 'concurrency is a positive integer', {
        option: 'concurrency',
        value: concurrency,
      });
    }
    const processor = await this._queueRun('process', () =>
      this.work({
        queue: options.queue,
        concurrency,
        onJob: (job) => this._queueHandle(options.queue, job, options.handler),
      }),
    );
    this._queueProcessors.add(processor);
    return {
      queue: options.queue,
      stop: async () => {
        if (this._queueProcessors.delete(processor)) {
          await processor.stop();
        }
      },
    };
  }

  /** Asks the server for an answer. */
  protected abstract sendPing(): Promise<void>;
  /** Adds jobs to a queue and answers their ids, in the same order. */
  protected abstract enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]>;
  /** Reads a job, or `undefined` when there is none. */
  protected abstract findJob(queue: string, id: string): Promise<JobInfo | undefined>;
  /** Starts a worker. */
  protected abstract work(options: WireProcessOptions): Promise<WireProcessor>;
  /** Closes the connection; workers are stopped already. */
  protected abstract disconnect(): Promise<void>;

  private _queueWire<D>(input: AddInput<D>): WireJob {
    const own = input.headers ?? {};
    for (const name of Object.keys(own)) {
      if (RESERVED_HEADERS.includes(name.toLowerCase())) {
        throw new DeveloperError(
          'leyyo.queue.reserved-header',
          'The connection writes this header',
          {
            header: name,
          },
        );
      }
    }
    this._queueCheckCount('delayMs', input.delayMs);
    this._queueCheckCount('retries', input.retries);
    this._queueCheckCount('retryDelayMs', input.retryDelayMs);
    this._queueCheckCount('priority', input.priority, MAX_PRIORITY);
    if (input.key !== undefined && (input.key.length === 0 || input.key.length > MAX_KEY_LENGTH)) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        `A key is from 1 to ${String(MAX_KEY_LENGTH)} characters`,
        { option: 'key', length: input.key.length },
      );
    }
    if (!this.hasUniqueKey && input.key !== undefined) {
      throw new DeveloperError(
        'leyyo.queue.no-unique-key',
        `The ${this.tech} driver keeps no unique keys`,
        { queue: this.name },
      );
    }
    if (!this.hasPriority && (input.priority ?? 0) > 0) {
      throw new DeveloperError(
        'leyyo.queue.no-priority',
        `The ${this.tech} driver takes jobs in the order they come`,
        { queue: this.name, priority: input.priority },
      );
    }
    const headers: Record<string, string> = {
      ...own,
      'content-type': 'application/json',
      'data-version': String(input.dataVersion ?? 1),
    };
    correlation.toEvent(headers);
    propagation.toHeaders(headers);
    return {
      value: JSON.stringify(input.data),
      headers,
      delayMs: input.delayMs ?? 0,
      priority: input.priority ?? 0,
      retries: input.retries ?? this._queueOptions.retries,
      retryDelayMs: input.retryDelayMs ?? this._queueOptions.retryDelayMs,
      isBackoff: input.isBackoff ?? this._queueOptions.isBackoff,
      ...(input.key === undefined ? {} : { key: input.key }),
    };
  }

  /** Runs a try of a job and measures it. */
  private async _queueHandle<D>(
    queue: string,
    wire: WireReceived,
    handler: (job: Job<D>) => Promise<void>,
  ): Promise<JobOutcome> {
    const startedAt = performance.now();
    const outcome = await this._queueRunJob(queue, wire, handler);
    queueMetrics.processed(
      this.name,
      queue,
      this._queueResultOf(outcome, wire),
      (performance.now() - startedAt) / 1000,
    );
    return outcome;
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
  ): Promise<JobOutcome> {
    let data: D;
    try {
      data = JSON.parse(wire.value) as D;
    } catch (e) {
      log.error('a job is not JSON', e, { queue, jobId: wire.id });
      return { isOk: false, error: e, isFinal: true };
    }
    const job: Job<D> = {
      queue,
      id: wire.id,
      data,
      dataVersion: Number(wire.headers['data-version'] ?? 1),
      headers: wire.headers,
      attempt: wire.attempt,
      progress: (percent) => this._queueProgress(wire, percent),
    };
    const correlationId = correlation.fromEvent(wire.headers);
    try {
      await asl.run(
        'event',
        () => {
          messaging.setAll({
            system: this.tech,
            destination: queue,
            messageId: wire.id,
            attempt: wire.attempt,
          });
          propagation.fromHeaders(wire.headers);
          wire.writeCallFields?.();
          return handler(job);
        },
        correlationId === undefined ? {} : { correlationId },
      );
      return { isOk: true };
    } catch (e) {
      // Data that breaks its type does not get better by trying again.
      const isFinal = e instanceof ValidationError;
      log.error('a job failed', e, { queue, jobId: wire.id, attempt: wire.attempt, isFinal });
      return { isOk: false, error: e, isFinal };
    }
  }

  private async _queueProgress(wire: WireReceived, percent: number): Promise<void> {
    if (wire.setProgress === undefined) {
      throw new DeveloperError(
        'leyyo.queue.no-progress',
        `The ${this.tech} driver keeps no progress`,
        { queue: this.name },
      );
    }
    if (!Number.isFinite(percent) || percent < 0 || percent > 100) {
      throw new DeveloperError('leyyo.queue.invalid-progress', 'A progress is from 0 to 100', {
        percent,
      });
    }
    await this._queueRun('progress', () => wire.setProgress?.(percent) ?? Promise.resolve());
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
        { option, value },
      );
    }
  }

  /** @throws {DeveloperError} `leyyo.queue.invalid-queue`. */
  private _queueCheckName(queue: string): void {
    if (!QUEUE.test(queue)) {
      throw new DeveloperError(
        'leyyo.queue.invalid-queue',
        'A queue is <domain>.<command> in kebab-case',
        { queue },
      );
    }
  }

  private async _queueRun<T>(op: string, call: () => Promise<T>): Promise<T> {
    if (!this.isConnected) {
      throw new QueueUnavailableError({ queue: this.name, op });
    }
    try {
      return await call();
    } catch (e) {
      if (e instanceof BaseError) {
        throw e;
      }
      throw QueueUnavailableError.from(e, { queue: this.name, op });
    }
  }
}
