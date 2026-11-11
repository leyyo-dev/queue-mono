import { isDeepStrictEqual } from 'node:util';
import {
  asl,
  BaseError,
  connections,
  correlation,
  DeveloperError,
  logger,
  messaging,
  propagation,
  sourceHookTool,
  messagingHookTool,
  messagingCommandTool,
  type MessagingReaderCommand,
  messagingPolicyTool,
  type MessagingEndpointInput,
  type MessagingPolicy,
  type MessagingTarget,
  sourceSettings,
  type HookSet,
  ValidationError,
  type SourceSettings,
} from '@leyyo/core';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { queueHooks, type QueueHook } from './hooks.ts';
import type { JobState } from './job-state.ts';
import { queueMetrics, type JobResult } from './metrics.ts';

/** The options every queue driver's options extend: how failed jobs are tried again. */
export interface QueueOptions {
  /** How many times a failed job is tried again before it fails for good; 3 by default. */
  readonly retries?: number | undefined;
  /** The wait before the first new try, in milliseconds; 1000 by default. */
  readonly retryDelayMs?: number | undefined;
  /** Doubles the wait before each further try; off by default (the wait stays the same). */
  readonly isBackoff?: boolean | undefined;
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
   * Gives the connection the hooks of its own (`.hook(...)` of its setup); its setup calls it
   * before it opens.
   */
  setHooks(own: HookSet<QueueHook>): void;
  /** Pauses the workers the command of the hub names (`docs/hooks.md` 7.4 of leyyo/common-mono). */
  pauseReaders(command: MessagingReaderCommand): Promise<void>;
  /** Resumes the workers the command names that no other pause holds. */
  resumeReaders(command: MessagingReaderCommand): Promise<void>;
}

/** A worker the hub may pause: its endpoint and how it starts again. */
interface QueueReader {
  readonly endpoint: MessagingEndpointInput;
  readonly start: () => Promise<WireProcessor>;
  processor: WireProcessor | undefined;
  isPaused: boolean;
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
  /**
   * The queue, by name or by its policy (`MessagingPolicy` of `@leyyo/core`); a service outside
   * a policy's readers is refused.
   */
  readonly queue: MessagingTarget;
  /**
   * Runs for each job in an `event` context of its own, with the correlation id of the call that
   * added it. A rejection is a failed try: the job is tried again until its `retries` are used up,
   * except for a `ValidationError`, which fails it at once.
   */
  readonly handler: (job: Job<D>) => Promise<void>;
  /** How many jobs this process runs at once; 1 by default. */
  readonly concurrency?: number;
  /** Why the worker is there, in a few words; it goes to the central application with it. */
  readonly reason?: string;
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
  private readonly _queueSettings: QueueSettings<O, C>;
  private readonly _queueLibrary: unknown;
  private _queueResolved: O | undefined;
  private _queueLeyyo: QueueBaseLeyyo<O> | undefined;
  private readonly _queueProcessors = new Set<WireProcessor>();
  private readonly _queueReaders = new Set<QueueReader>();
  private _queueOpenedAt: number | undefined;
  private _queueSharedWith: { readonly area: string; readonly name: string } | undefined;
  private _queueOwnHooks: HookSet<QueueHook> | undefined;
  private readonly _queueWriters = new Map<string, () => void>();

  /**
   * Takes the driver, the name, where the settings come from and what `.native(...)` gave. Options
   * given in code are checked here; a config when it is read.
   * @throws {DeveloperError} `leyyo.queue.invalid-name`, `leyyo.queue.invalid-options`.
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
    this._queueSettings = settings;
    this._queueLibrary = library;
    if ('options' in settings) {
      this._queueCheckOptions(settings.options);
    }
  }

  /**
   * The view of the connection for the packages of leyyo.
   * @internal
   */
  get $leyyo(): QueueBaseLeyyo<O> {
    this._queueLeyyo ??= {
      options: () => this.resolved(),
      library: this._queueLibrary,
      setHooks: (own) => {
        this._queueOwnHooks = own;
      },
      pauseReaders: (command) => this._queuePauseReaders(command),
      resumeReaders: (command) => this._queueResumeReaders(command),
    };
    return this._queueLeyyo;
  }

  /**
   * The options, resolved once: those given in code, or the values of the config, read after the
   * config is loaded. Drivers read them when they connect.
   * @throws {ConfigLoadError}, {DeveloperError} `leyyo.queue.wrong-config`,
   * `leyyo.queue.invalid-options`.
   */
  protected resolved(): O {
    if (this._queueResolved === undefined) {
      const read = sourceSettings.read(this._queueSettings, { area: 'queue', name: this.name });
      const options = 'options' in read ? read.options : this.toOptions(read.config);
      this._queueCheckOptions(options);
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
   * The attached connection of the root driver a driver built on it shares (`dsr.5.5`): of the same
   * class as `own` (the connection the driver would open), without `.native(...)`, and with the
   * same connection parameters, compared after the config is resolved. `undefined` when none
   * matches; the driver then opens `own`.
   * @throws {DeveloperError} `leyyo.queue.ambiguous-share` when several match.
   */
  protected shareOf<R extends QueueRoot>(own: R, attached: readonly R[]): R | undefined {
    const wanted = plain(own.$leyyo.options());
    const matches = attached.filter(
      (r) =>
        r.constructor === own.constructor &&
        r.$leyyo.library === undefined &&
        own.$leyyo.library === undefined &&
        isDeepStrictEqual(plain(r.$leyyo.options()), wanted),
    );
    if (matches.length > 1) {
      throw new DeveloperError(
        'leyyo.queue.ambiguous-share',
        'Several connections have the parameters of this queue connection',
        {
          queue: this.name,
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
        connection: shared.name,
      });
    }
    return shared;
  }

  /**
   * The client of the driver's library, for what Leyyo does not offer.
   * @throws {DeveloperError} `leyyo.queue.not-open` before the connection is open.
   */
  abstract get native(): N;

  /** Whether the connection is open. */
  abstract get isConnected(): boolean;

  /**
   * Opens the connection; the lifecycle calls it at bootstrap, after the config is loaded. Once it
   * is open, the hooks are told (`opened`, with the connection it shares), without waiting for
   * them: the connection's own (`.hook(...)` of its setup) when it has any, else those of
   * `queues.hook(...)` and of every data source.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong, and what the
   * driver throws.
   */
  async connect(): Promise<void> {
    await this.open();
    if (this._queueOpenedAt !== undefined) {
      return;
    }
    this._queueOpenedAt = Date.now();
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
   * Stops the workers, waits for their running jobs, then closes the connection. The same hooks as
   * at `connect` are told (`closed`), without waiting for them.
   */
  async close(): Promise<void> {
    const running = [...this._queueProcessors];
    this._queueProcessors.clear();
    this._queueReaders.clear();
    await Promise.allSettled(running.map((p) => p.stop()));
    try {
      await this.disconnect();
    } finally {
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
    }
  }

  /**
   * Opens the connection of the driver; the base calls it from `connect`. Does nothing when it is
   * open.
   */
  protected abstract open(): Promise<void>;

  /**
   * Tells the base that the connection uses an attached connection of another area (`dsr.5.5`),
   * e.g. `markShared('cache', shared.name)`; the `opened` event of the hooks names it. A driver
   * calls it in `open`, where it decides to share.
   */
  protected markShared(area: string, name: string): void {
    this._queueSharedWith = { area, name };
  }

  /**
   * Asks the server for an answer; the health check of the connection.
   * @throws {QueueUnavailableError} When it does not answer.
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
   */
  async add<D>(queue: MessagingTarget, input: AddInput<D>): Promise<string> {
    const [id] = await this.addMany(queue, [input]);
    return id ?? '';
  }

  /** Adds jobs of one queue together and answers their ids, in the same order. */
  async addMany<D>(target: MessagingTarget, inputs: readonly AddInput<D>[]): Promise<string[]> {
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    messagingPolicyTool.warnUsed('queue', target, 'writer');
    if (inputs.length === 0) {
      return [];
    }
    const jobs = inputs.map((i) => this._queueWire(i));
    const ids = await this._queueRun('add', () => this.enqueue(queue, jobs));
    queueMetrics.added(this.name, queue, ids.length);
    this._queueWriterOf(queue, messagingPolicyTool.policyOf(target))();
    return ids;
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
    messagingHookTool.declared(
      queueHooks,
      this._queueWriterEndpoint(queue, messagingPolicyTool.policyOf(target)),
    );
  }

  /** The marker of the producer side of a queue, made on its first add. */
  private _queueWriterOf(queue: string, policy: MessagingPolicy | undefined): () => void {
    let marker = this._queueWriters.get(queue);
    if (marker === undefined) {
      marker = messagingHookTool.observer(queueHooks, this._queueWriterEndpoint(queue, policy));
      this._queueWriters.set(queue, marker);
    }
    return marker;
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
   * @throws {DeveloperError} `leyyo.queue.no-job-state` on a driver that cannot tell.
   */
  async getJob(target: MessagingTarget, id: string): Promise<JobInfo | undefined> {
    const queue = messagingPolicyTool.nameOf(target);
    this._queueCheckName(queue);
    if (!this.hasJobState) {
      throw new DeveloperError(
        'leyyo.queue.no-job-state',
        `The ${this.tech} driver cannot tell where a job is`,
        {
          queue: this.name,
          hint: `The ${this.tech} system cannot read a job by its id (hasJobState is false).`,
          fix: 'Check hasJobState before getJob(...), keep the state of the job yourself (e.g. from its handler), or use a driver with job states (QueueBullmq, QueuePgboss).',
        },
      );
    }
    return this._queueRun('getJob', () => this.findJob(queue, id));
  }

  /**
   * Starts a worker of a queue in this process.
   * @throws {DeveloperError} `leyyo.queue.invalid-queue`, `leyyo.queue.invalid-options`, and
   * `leyyo.core.messaging.not-allowed` when the service is not among the readers of the queue's
   * policy.
   * @throws {QueueUnavailableError} When the server does not take it.
   */
  async process<D>(options: ProcessOptions<D>): Promise<Processor> {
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
    const observe = messagingHookTool.observer(queueHooks, endpoint);
    const start = (): Promise<WireProcessor> =>
      this._queueRun('process', () =>
        this.work({
          queue,
          concurrency,
          onJob: (job) => {
            observe();
            return this._queueHandle(queue, job, options.handler);
          },
        }),
      );
    // The hub may pause the worker; it starts paused when a pause holds. Its jobs wait in the
    // queue meanwhile, so none is lost.
    const reader: QueueReader = { endpoint, start, processor: undefined, isPaused: false };
    const held = messagingCommandTool.pauseOf('queue', endpoint);
    if (held === undefined) {
      reader.processor = await start();
      this._queueProcessors.add(reader.processor);
    } else {
      reader.isPaused = true;
      this._queueTellPaused(reader, held, true);
    }
    this._queueReaders.add(reader);
    return {
      queue,
      stop: async () => {
        this._queueReaders.delete(reader);
        const processor = reader.processor;
        reader.processor = undefined;
        if (processor !== undefined && this._queueProcessors.delete(processor)) {
          await processor.stop();
        }
      },
    };
  }

  /** Stops the workers the command names; their jobs wait in the queue. */
  private async _queuePauseReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._queueReaders]) {
      if (reader.isPaused || !messagingCommandTool.matches(command, reader.endpoint)) {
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

  /** Starts again the paused workers the command names, when no other pause holds them. */
  private async _queueResumeReaders(command: MessagingReaderCommand): Promise<void> {
    for (const reader of [...this._queueReaders]) {
      if (
        !reader.isPaused ||
        !messagingCommandTool.matches(command, reader.endpoint) ||
        messagingCommandTool.pauseOf('queue', reader.endpoint) !== undefined
      ) {
        continue;
      }
      reader.isPaused = false;
      const processor = await reader.start();
      // Stopped meanwhile: the worker or the connection was closed while it started.
      if (!this._queueReaders.has(reader)) {
        await processor.stop();
        continue;
      }
      reader.processor = processor;
      this._queueProcessors.add(processor);
      this._queueTellPaused(reader, command, false);
    }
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
            hint: `The connection writes ${RESERVED_HEADERS.join(', ')} itself, so every worker reads them the same way.`,
            fix: 'Remove the header from headers; give the version with dataVersion, and the correlation id travels on its own from the calling context.',
          },
        );
      }
    }
    const defaults = this.resolved();
    this._queueCheckCount('delayMs', input.delayMs);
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
    if (!this.hasUniqueKey && input.key !== undefined) {
      throw new DeveloperError(
        'leyyo.queue.no-unique-key',
        `The ${this.tech} driver keeps no unique keys`,
        {
          queue: this.name,
          hint: `The ${this.tech} system keeps no unique keys (hasUniqueKey is false), so a key would not stop a second job.`,
          fix: 'Leave key out on this driver and make the handler idempotent, or use a driver with unique keys (check hasUniqueKey).',
        },
      );
    }
    if (!this.hasPriority && (input.priority ?? 0) > 0) {
      throw new DeveloperError(
        'leyyo.queue.no-priority',
        `The ${this.tech} driver takes jobs in the order they come`,
        {
          queue: this.name,
          priority: input.priority,
          hint: `The ${this.tech} system takes jobs in the order they come (hasPriority is false); a priority would be ignored.`,
          fix: 'Leave priority out (or 0) on this driver, add urgent jobs to a queue of their own, or use a driver with priorities (check hasPriority).',
        },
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
      retries: input.retries ?? defaults.retries ?? 3,
      retryDelayMs: input.retryDelayMs ?? defaults.retryDelayMs ?? 1000,
      isBackoff: input.isBackoff ?? defaults.isBackoff ?? false,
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
        {
          queue: this.name,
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
   * ping, which tells whether it is back), and the result of the call tells its state
   * (`connections` of `@leyyo/core`).
   */
  private async _queueRun<T>(op: string, call: () => Promise<T>): Promise<T> {
    const connection = connections.find('queue', this.name);
    if (op !== 'ping') {
      connection?.assertUp();
    }
    try {
      if (!this.isConnected) {
        throw new QueueUnavailableError({ queue: this.name, op });
      }
      const result = await call();
      connection?.report();
      return result;
    } catch (e) {
      const error =
        e instanceof BaseError ? e : QueueUnavailableError.from(e, { queue: this.name, op });
      connection?.report(error);
      throw error;
    }
  }
}
