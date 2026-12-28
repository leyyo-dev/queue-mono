import {
  builtin,
  CALL_REQUEST,
  callSignal,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  isolated,
  type IsolatedTarget,
  lazyFqnOf,
  lazyHost,
  lazyRecords,
  logger,
  messagingPolicyTool,
  nameOf,
  registry,
  setupError,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type LazyEntryLike,
  type LazyHost,
  type LazyHostData,
  type LazyRecord,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import {
  type Job,
  type JobOutcome,
  type ProcessOptions,
  type Processor,
  QUEUE_DEFAULT_NAME,
  type WireReceived,
} from './base.ts';
import { DeliveryModeItems, type DeliveryMode } from './delivery-mode.ts';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { QueueWorkerStoppedError } from './errors/queue-worker-stopped.error.ts';
import { queues } from './pool.ts';
import { FQN } from './leyyo/namespace.ts';

const log = logger.named(FQN.of('WorkerPool'));

/**
 * A compiled worker method: prepared for `mount`, held back until `start`, or waiting for its
 * optional connection that is down.
 */
interface WaitingWorker {
  /** The class name of a decorated worker, the FQN of a lazy one. */
  readonly cls: string;
  readonly target: string;
  readonly connection: string;
  /** `<connection>/<queue>`. */
  readonly key: string;
  readonly options: ProcessOptions;
}

/** The worker methods of a class, compiled by `prepare`, with the connection they run on. */
interface CompiledClass {
  /** The class name of a decorated worker, the FQN of a lazy one. */
  readonly name: string;
  readonly connection: string;
  /** How its methods take their jobs; one mode for the class. */
  readonly mode: DeliveryMode;
  readonly entries: readonly WaitingWorker[];
}

/** The `@OnJob` methods of a worker class, compiled: the plan of each queue it runs. */
interface CompiledWorker {
  readonly plans: ReadonlyMap<string, HandlerPlan>;
}

/**
 * A lazy worker, its class loaded on its first job: declared with `workers.lazy`, or a class of
 * `@Lazy()` known from its record (`src/leyyo/gen/lazy.ts` of `leyyo extract`).
 */
interface LazyWorker {
  readonly options: LazyWorkerOptions;
  readonly host: LazyHost<CompiledWorker>;
  /**
   * Known from its record: its class keeps the declaration (`@Worker`, `@OnJob`), compared with
   * the record when it loads; one of `workers.lazy` declares nothing on its class.
   */
  readonly isRecorded: boolean;
  /** The concurrency of each queue of a recorded worker, by queue name, as its `@OnJob` gives it. */
  readonly concurrencies?: ReadonlyMap<string, number>;
  /** The compile options of `prepare`, which the load of the class uses. */
  compile: CompileOptions;
  /**
   * The class of a worker of `@Lazy() @Isolated()` (its record says `isolated`): every job runs in
   * a worker thread of its own (`isolated.run`), which loads the class; this process never does.
   */
  readonly isolated?: IsolatedTarget;
}

/**
 * A job of an isolated worker as it crosses into its worker thread: the job without its signal
 * and its progress, which the worker thread takes from its call.
 */
type IsolatedJob = Omit<Job, 'signal' | 'progress'>;

/** What the worker thread of an isolated job tells the main thread while the job runs. */
interface IsolatedJobNotice {
  readonly progress: number;
}

/** The name of the invoker that runs a job of an isolated worker in its worker thread. */
const JOB_INVOKER = 'leyyo.queue.job';

/** Options of `@Worker`; they hold for every queue of the class. */
export interface WorkerOptions {
  /** The queue connection it takes jobs from; `main` when left out. */
  readonly connection?: string;
}

/** Options of `@OnJob`. */
export interface OnJobSpec {
  /** The queue, by name or by its policy. */
  readonly queue: MessagingTarget;
  /** How many jobs of the queue this process runs at once; 1 by default. */
  readonly concurrency?: number;
}

/**
 * Options of `workers.lazy`: those of `@Worker` and `@OnJob` and the queues its `@OnJob` methods
 * run, read at start without importing the class (its one declaration).
 */
export interface LazyWorkerOptions extends WorkerOptions {
  /**
   * The queues, by name or by their policy, whose workers start at start; each is run by the
   * `@OnJob` method of the class that names it, and the class names no other.
   */
  readonly queues: readonly MessagingTarget[];
  /** How many jobs of each of its queues this process runs at once; 1 by default. */
  readonly concurrency?: number;
}

/** The job a worker method runs: `ctx.get(QUEUE_JOB)` for its id, attempt, headers and progress. */
export const QUEUE_JOB = token<Job>(FQN.of('QueueJob'));

declare module '@leyyo/core' {
  interface StereotypeMap {
    worker: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('worker')) {
  stereotypes.define('worker', {
    description: 'A class that runs the jobs of queues',
    suffix: 'worker',
    overrides: ['service', 'host'],
  });
}

const workerDef = builtin(FQN.of('Worker'), () =>
  defineHost<WorkerOptions | undefined>({
    fqn: FQN.of('Worker'),
    context: 'queue',
    stereotype: 'worker',
  }),
);

const onJobDef = builtin(FQN.of('OnJob'), () =>
  defineEndpoint<OnJobSpec>({
    fqn: FQN.of('OnJob'),
    context: 'queue',
    validate: ({ queue, concurrency }) => {
      if (concurrency !== undefined && (!Number.isSafeInteger(concurrency) || concurrency < 1)) {
        throw new DeveloperError(
          'leyyo.queue.invalid-options',
          'concurrency is a positive integer',
          {
            option: 'concurrency',
            value: concurrency,
            hint: 'concurrency is how many jobs of the queue one process runs at the same time; at least 1.',
            fix: `Give a positive integer: @OnJob('${messagingPolicyTool.nameOf(queue)}', { concurrency: 5 }), or leave it out for 1.`,
          },
        );
      }
    },
  }),
);

/**
 * A class whose `@OnJob` methods run the jobs of queues, the job side of a controller. Each job is
 * run by one worker of all the instances of the service; workers are injectable.
 * ```ts
 * @Worker()
 * export class WelcomeMailWorker {
 *   @OnJob('emails.send-welcome', { concurrency: 5 })
 *   @Input(SendWelcomeDto)
 *   async send(data: SendWelcomeDto): Promise<void> { ... }
 * }
 * ```
 */
export const Worker = workerDef.factory((options?: WorkerOptions) => workerDef.decorate(options));

/** What `@OnJob` keeps of its arguments; the record of a lazy worker is read with it too. */
const onJobSpecOf = (
  queue: MessagingTarget,
  options: { concurrency?: number } = {},
): OnJobSpec => ({
  ...options,
  queue,
});

/**
 * A method of a `@Worker` that runs the jobs of a queue. The data goes through `@Input` first;
 * data that does not pass it fails the job at once, without retries.
 * The queue may be given by its policy (`MessagingPolicy` of `@leyyo/core`):
 * `@OnJob(SendWelcome)`; a service outside its readers is refused at bootstrap. Its arguments are
 * kept as written (`lazyRecords.keepArgs`), so the record of a `@Lazy()` worker compares with them.
 */
export const OnJob = onJobDef.factory(
  (...args: [queue: MessagingTarget, options?: { concurrency?: number }]) =>
    onJobDef.decorate(lazyRecords.keepArgs(onJobSpecOf(...args), args)),
);

/** Options of `workers.mount`. */
export interface WorkerMountOptions extends CompileOptions {
  /**
   * The worker classes; by default every `@Worker` class of `container` (the global one by
   * default), so an application with its own `classes` mounts only its own.
   */
  readonly workers?: readonly AnyClass[];
  /**
   * How the jobs reach the workers: `pull` starts a worker of the driver per method, `push` none,
   * and the platform's jobs come through `workers.deliver(...)`. The mode of `useMode` when left
   * out (`pull` by default).
   */
  readonly mode?: DeliveryMode;
}

/** Options of `workers.deliver`. */
export interface WorkerDeliverOptions {
  /** The queue connection of the worker; `main` when left out. */
  readonly connection?: string;
}

/** The workers of the process: started once, after the connections are open. */
export interface WorkerPool {
  /**
   * Compiles the worker methods, before any connection opens: each class of a pulling worker
   * becomes an inbound user of its connection (`use(cls, 'inbound')` of `@leyyo/core`), so the
   * connection opens at start, and `mount` starts it. A pushed worker (`mode: 'push'`) takes
   * nothing from its connection and opens nothing. The pulling workers of a connection whose
   * workers are off (`listeners: false`, `QUEUE_<DRIVER>_LISTENERS=off`, `QUEUE_LISTENERS=off`)
   * are held back instead, logged once at `info`, until `start`. `QueueHost` calls it at bootstrap.
   * A worker whose connection is not attached yet is compiled and kept (`unattached`) until
   * `prepareLate` of its connection; `mount` refuses the ones still left (`leyyo.queue.not-found`).
   * @throws {DeveloperError} `leyyo.queue.duplicate-queue`,
   * `leyyo.queue.invalid-options`, `leyyo.core.connections.inbound-on-outbound` for a worker of an
   * outbound driver, and the checks of `compileHandler`; for a lazy worker
   * `leyyo.queue.lazy-without-unit` when no unit lists its FQN, and
   * `leyyo.queue.lazy-declared-twice` for its class imported before the start with options on
   * `@Worker` or `@OnJob`; `leyyo.queue.duplicate-worker` for a record that `workers.lazy`
   * declares too, `leyyo.queue.no-queues` for a record without a queue, and
   * `leyyo.queue.request-inbound` for a pulling worker on a connection of the request scope.
   *
   * A class of `@Lazy()` with a record (`lazyRecords.of('worker')`, registered by
   * `src/leyyo/gen/lazy.ts`) starts its queues from the record, importing nothing, and loads on its
   * first job; its class is compared with the record then (`lazyRecords.verify`: a stale record is
   * a developer warning, and a job of a recorded queue its class no longer runs fails its try,
   * retried and then `failed` like any failure). Such a class loaded at start anyway is mounted as
   * an eager worker, from its class, and compared with its record there.
   */
  prepare(options?: WorkerMountOptions): void;
  /**
   * Declares a lazy worker: a worker known by the FQN of its class (or its `lazyEntry` handle),
   * whose queues start at start like any worker's (an inbound user of its connection when it
   * pulls), while its file is imported only when its first job comes, pulled or pushed
   * (`workers.deliver`). The FQN is an entry of a unit (`defineUnit` of `@leyyo/core`), loaded
   * through the catalog into the application's container; the class has `@Fqn(fqn)`, `@Worker()`
   * without options and an `@OnJob` method without options for each declared queue. A load that
   * fails fails that try of the job, which is tried again until its retries are used up and then
   * stays `failed`, like any failure, and the next job loads again; the worker never stops for it.
   * A class mounted with `@Worker` alone stays eager. Called before the application starts (where
   * the units are defined).
   * ```ts
   * workers.lazy('velo.reports.ReportWorker', { queues: ['reports.build-report'], concurrency: 2 });
   * ```
   * @throws {DeveloperError} `leyyo.queue.invalid-worker` for a malformed FQN, `leyyo.queue.no-queues`,
   * `leyyo.queue.invalid-options` for a concurrency that is no positive integer,
   * `leyyo.queue.duplicate-worker` for an FQN declared already, `leyyo.queue.lazy-after-start`
   * once the workers were prepared.
   */
  lazy(entry: LazyEntryLike, options: LazyWorkerOptions): void;
  /**
   * Starts each prepared worker method with its queue (`prepare` runs first, with these options,
   * when nothing was prepared). A worker of an optional connection that is down waits for it
   * (`mountWaiting`). `QueueHost` calls it once the start's checks passed (`@OnServe`).
   * @throws {DeveloperError} the checks of `prepare` and of `process`, and
   * `leyyo.queue.not-found` for a worker whose connection is still not attached (nothing is
   * started then).
   */
  mount(options?: WorkerMountOptions): Promise<void>;
  /**
   * Takes in the workers that `prepare` kept for a connection attached after it (record-39), as
   * `prepare` does for one attached in time: each pulling class becomes an inbound user of the
   * connection, so it opens at its start, or is held back when its workers are off. The next
   * `mount` starts them. `QueueHost` calls it as the connection is attached, after it made the
   * connection known to `connections`. After `mount` there is nothing to take in: `mount` refused
   * what was left, so a connection attached while the application runs has no prepared worker.
   * @throws {DeveloperError} `leyyo.core.connections.inbound-on-outbound` and
   * `leyyo.queue.request-inbound`, as `prepare`.
   */
  prepareLate(connection: string): void;
  /**
   * The names of the connections that prepared workers name and that are not attached, each once.
   */
  unattached(): readonly string[];
  /**
   * Starts the workers held back at start (`prepare`), of one connection or of all; their
   * connection opens when it is not open yet. A worker of an optional connection that is down
   * waits for it. Called by the application (a command, a hub message) when the pod should run
   * jobs.
   * @throws {BaseError} what `process` throws for a required connection.
   */
  start(connection?: string): Promise<void>;
  /** The worker classes held back at start, of one connection or of all, not started yet. */
  held(connection?: string): readonly string[];
  /**
   * Starts the workers of an optional connection that was down when they were mounted: the restore
   * of the connection (`ConnectionSpec.restore` of `@leyyo/core`), run by the core each time it is
   * back. A worker that cannot start keeps waiting; the first error comes out, so the core runs it
   * again with backoff (an unavailable error marks the connection down, and its return runs it
   * again). A developer error (a mistake of the setup) never heals: that worker is dropped and
   * logged as `error`.
   * @throws {Error} the first error of a worker that could not start.
   */
  mountWaiting(connection: string): Promise<void>;
  /** The worker classes waiting for their connection to take them, of one connection or of all. */
  waiting(connection?: string): readonly string[];
  /**
   * Sets how the next `mount` starts the workers when its options say nothing: `push` where a
   * platform hands the jobs over (an edge queue consumer, a function triggered by a queue), so
   * `QueueHost` mounts them that way at the start (`@OnServe`). Call it before the start; workers mounted
   * already keep their mode.
   * @throws {DeveloperError} `leyyo.queue.invalid-options` for another mode.
   */
  useMode(mode: DeliveryMode): void;
  /** The mode `mount` uses when its options say nothing; `pull` by default. */
  readonly mode: DeliveryMode;
  /**
   * Runs jobs a platform pushed in the `@OnJob` method of their queue, mounted with
   * `mode: 'push'`, and answers the outcome of each in their order (`Processor.deliver`): the host
   * of the platform acknowledges a job that is `isOk`, gives back one that failed a try, and
   * fails for good (a dead letter, no retry) one that is `isFinal`. After `stop` (a shutdown)
   * every job is answered as a failed try, so the platform delivers it again.
   * ```ts
   * export default {
   *   async queue(batch) {
   *     const outcomes = await workers.deliver('emails.send-welcome', batch.messages.map(toWire));
   *     batch.messages.forEach((m, i) => (outcomes[i]?.isOk ? m.ack() : m.retry()));
   *   },
   * };
   * ```
   * @throws {DeveloperError} `leyyo.queue.not-found` for an unknown connection,
   * `leyyo.queue.no-push-worker` when no method of the queue is mounted, `leyyo.queue.not-push`
   * when it is mounted with `mode: 'pull'`, and the checks of `Processor.deliver`.
   */
  deliver(
    queue: MessagingTarget,
    jobs: readonly WireReceived[],
    options?: WorkerDeliverOptions,
  ): Promise<JobOutcome[]>;
  /** Stops every worker; `QueueHost` calls it at shutdown, before the connections close. */
  stop(): Promise<void>;
  /** The running workers, one per `@OnJob` method. */
  list(): Processor[];
  /**
   * Only for tests: forgets the workers, the prepared, held and waiting ones without stopping
   * them, and the mode.
   */
  $testReset(): void;
}

class WorkerPoolImpl implements WorkerPool {
  private readonly _processors: Processor[] = [];
  // `<connection>/<queue>` → its running worker, for `deliver`.
  private readonly _byQueue = new Map<string, Processor>();
  private _mode: DeliveryMode = 'pull';
  /** Set by `stop` (a shutdown), cleared by the next `mount`. */
  private _isStopped = false;
  // `<connection>/<queue>` → `<class>.<method>`, so a queue has one worker method per process.
  private _owners = new Map<string, string>();
  private readonly _waiting: WaitingWorker[] = [];
  /** The worker methods `prepare` compiled for `mount`. */
  private _prepared: WaitingWorker[] | undefined;
  /** The worker methods held back at start, until `start`. */
  private readonly _held: WaitingWorker[] = [];
  /** The lazy workers declared (`lazy`), by FQN; prepared with the others. */
  private readonly _lazy = new Map<string, LazyWorker>();
  /** Whether `prepare` ran; a lazy worker declared later would never start. */
  private _isPrepared = false;
  /** The workers compiled by `prepare` whose connection was not attached, until `prepareLate`. */
  private _unattached: CompiledClass[] = [];

  get mode(): DeliveryMode {
    return this._mode;
  }

  useMode(mode: DeliveryMode): void {
    this._mode = this._checkMode(mode);
  }

  lazy(entry: LazyEntryLike, options: LazyWorkerOptions): void {
    const host = this._lazyHost(entry);
    const fqn = host.fqn;
    if (options.queues.length === 0) {
      throw new DeveloperError('leyyo.queue.no-queues', 'workers.lazy takes at least one queue', {
        worker: fqn,
        hint: 'A lazy worker starts at start with the queues it declares, before its class is loaded; without one it would never run.',
        fix: `workers.lazy('${fqn}', { queues: ['reports.build-report'] }).`,
      });
    }
    const { concurrency } = options;
    if (concurrency !== undefined && (!Number.isSafeInteger(concurrency) || concurrency < 1)) {
      throw new DeveloperError('leyyo.queue.invalid-options', 'concurrency is a positive integer', {
        option: 'concurrency',
        value: concurrency,
        worker: fqn,
        hint: 'concurrency is how many jobs of each queue one process runs at the same time; at least 1.',
        fix: `Give a positive integer: workers.lazy('${fqn}', { queues: [...], concurrency: 5 }), or leave it out for 1.`,
      });
    }
    if (this._isPrepared) {
      throw new DeveloperError(
        'leyyo.queue.lazy-after-start',
        `The lazy worker ${fqn} is declared after the workers were prepared`,
        {
          worker: fqn,
          hint: 'Workers start once, when the queue connections open at bootstrap; a worker declared later would never start.',
          fix: `Call workers.lazy('${fqn}', { ... }) where the units are defined, before the application starts.`,
        },
      );
    }
    if (this._lazy.has(fqn)) {
      throw new DeveloperError(
        'leyyo.queue.duplicate-worker',
        `The lazy worker ${fqn} is declared twice`,
        {
          worker: fqn,
          hint: 'A lazy worker is known by its FQN and starts once, so it is declared once.',
          fix: `Declare ${fqn} once with workers.lazy('${fqn}', { ... }), with all its queues.`,
        },
      );
    }
    this._lazy.set(fqn, { options, host, isRecorded: false, compile: {} });
  }

  prepare(options: WorkerMountOptions = {}): void {
    const {
      container = globalContainer,
      workers = container.classesBy(workerDef),
      mode = this._mode,
      ...given
    } = options;
    const compile = { ...given, container };
    this._checkMode(mode);
    // Kept only once every class passed, so a failed prepare leaves nothing behind.
    const owners = new Map(this._owners);
    // Set first: a lazy worker declared after a prepare, even a failed one, would never start.
    this._isPrepared = true;
    const compiled: CompiledClass[] = [];
    const records = new Map<string, LazyRecord>();
    for (const record of lazyRecords.of('worker')) {
      if (this._lazy.get(record.fqn)?.isRecorded === false) {
        throw setupError(
          'leyyo.queue.duplicate-worker',
          `The worker ${record.fqn} is marked @Lazy() and declared with workers.lazy as well`,
          {
            worker: record.fqn,
            file: record.file,
            hint: 'A worker is known by its FQN and starts once, so it has one declaration: the record leyyo extract wrote of its @Lazy() class, or workers.lazy.',
            fix: `Keep @Lazy() on the class and remove workers.lazy('${record.fqn}', { ... }), or the other way round.`,
          },
        );
      }
      records.set(record.fqn, record);
    }
    for (const cls of workers) {
      const fqn = nameOf(cls);
      const declared = this._lazy.get(fqn);
      if (declared !== undefined && !declared.isRecorded) {
        // A lazy worker's class imported before the start (by other code): its declaration is
        // still the lazy one, and the class may declare nothing.
        this._checkLazyClass(cls, fqn);
        continue;
      }
      if (records.delete(fqn)) {
        // A class of `@Lazy()` loaded at start (core warns of it, unless `LEYYO_LAZY=off`) is
        // mounted as an eager one, from its class; its record is only compared with the class.
        this._lazy.delete(fqn);
        lazyRecords.verify(fqn, this._recordDataOf(cls));
      }
      compiled.push({ name: cls.name, mode, ...this._compile(cls, compile, mode, owners) });
    }
    // The classes of `@Lazy()` not loaded: started from their records, importing nothing.
    for (const record of records.values()) {
      this._lazy.set(record.fqn, this._fromRecord(record));
    }
    for (const [fqn, declared] of this._lazy) {
      declared.host.check();
      declared.compile = compile;
      compiled.push({ name: fqn, mode, ...this._prepareLazy(fqn, declared, mode, owners) });
    }
    // One whose connection is not attached yet waits for it (`prepareLate`, record-39).
    const attached = compiled.filter((c) => queues.find(c.connection) !== undefined);
    const { prepared, held } = this._assign(attached);
    this._owners = owners;
    this._unattached = compiled.filter((c) => !attached.includes(c));
    this._hold(held);
    this._prepared = prepared;
  }

  prepareLate(connection: string): void {
    const late = this._unattached.filter((u) => u.connection === connection);
    const { prepared, held } = this._assign(late);
    this._unattached = this._unattached.filter((u) => !late.includes(u));
    this._hold(held);
    // `_prepared` is there while one is unattached: `mount` refuses to run with any left.
    this._prepared?.push(...prepared);
  }

  unattached(): readonly string[] {
    return [...new Set(this._unattached.map((u) => u.connection))];
  }

  /**
   * Makes each compiled class a user of its attached connection and gives back its methods: the
   * ones to start, and the ones held back since the workers of their connection are off.
   */
  private _assign(compiled: readonly CompiledClass[]): {
    prepared: WaitingWorker[];
    held: WaitingWorker[];
  } {
    const prepared: WaitingWorker[] = [];
    const held: WaitingWorker[] = [];
    for (const { name, connection: queue, mode, entries } of compiled) {
      const connection = connections.find('queue', queue);
      // The class runs the jobs of the connection (`usedBy` of /infra/ready). A pushed worker
      // takes nothing from it, so it opens nothing at start and is never held back; nor does a
      // class without a worker method.
      if (mode !== 'push' && entries.length > 0) {
        this._checkScope(name, queue);
      }
      if (mode === 'push' || entries.length === 0) {
        connection?.use(name);
        prepared.push(...entries);
      } else if (queues.get(queue).$leyyo.isListening()) {
        connection?.use(name, 'inbound');
        prepared.push(...entries);
      } else {
        connection?.assertInbound(name);
        connection?.use(name);
        held.push(...entries);
      }
    }
    return { prepared, held };
  }

  /** Keeps the worker methods held back until `start`, logged once per connection. */
  private _hold(held: readonly WaitingWorker[]): void {
    this._held.push(...held);
    const byConnection = new Map<string, Set<string>>();
    for (const entry of held) {
      byConnection.set(
        entry.connection,
        (byConnection.get(entry.connection) ?? new Set()).add(entry.cls),
      );
    }
    for (const [connection, names] of byConnection) {
      log.info('workers held back until workers.start(...)', {
        connection,
        workers: [...names],
      });
    }
  }

  async mount(options: WorkerMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
    }
    const [missing] = this._unattached;
    if (missing !== undefined) {
      // As before record-39: a worker whose connection is never attached stops the start.
      queues.get(missing.connection);
    }
    const prepared = this._prepared ?? [];
    this._prepared = undefined;
    this._isStopped = false;
    try {
      for (const entry of prepared) {
        await this._mountOne(entry);
      }
    } catch (e) {
      await this.stop();
      throw e;
    }
  }

  async start(connection?: string): Promise<void> {
    const started = new Set<string>();
    for (const entry of this._held.filter(
      (h) => connection === undefined || h.connection === connection,
    )) {
      this._held.splice(this._held.indexOf(entry), 1);
      if (!started.has(`${entry.connection}/${entry.cls}`)) {
        started.add(`${entry.connection}/${entry.cls}`);
        connections.find('queue', entry.connection)?.use(entry.cls, 'inbound');
      }
      await this._mountOne(entry);
    }
  }

  held(connection?: string): readonly string[] {
    return [
      ...new Set(
        this._held
          .filter((h) => connection === undefined || h.connection === connection)
          .map((h) => h.cls),
      ),
    ];
  }

  async mountWaiting(connection: string): Promise<void> {
    let failure: { readonly error: unknown } | undefined;
    for (const entry of this._waiting.filter((w) => w.connection === connection)) {
      try {
        const processor = await queues.get(connection).process(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._add(entry.key, processor);
      } catch (e) {
        if (this._isDown(connection, e)) {
          // Down again: the core marks it down and runs this again once it is back.
          throw e;
        }
        if (e instanceof DeveloperError) {
          // A mistake of the setup never heals by trying again: dropped, loudly.
          this._waiting.splice(this._waiting.indexOf(entry), 1);
          log.error('a worker could not start', e, { connection, worker: entry.target });
          continue;
        }
        // Kept waiting, never dropped: the core runs this again with backoff.
        log.debug('a worker could not start', e, { connection, worker: entry.target });
        failure ??= { error: e };
      }
    }
    if (failure !== undefined) {
      throw failure.error;
    }
  }

  waiting(connection?: string): readonly string[] {
    return [
      ...new Set(
        this._waiting
          .filter((w) => connection === undefined || w.connection === connection)
          .map((w) => w.cls),
      ),
    ];
  }

  async deliver(
    queue: MessagingTarget,
    jobs: readonly WireReceived[],
    options: WorkerDeliverOptions = {},
  ): Promise<JobOutcome[]> {
    const found = queues.get(options.connection);
    const connection = found.name;
    const name = messagingPolicyTool.nameOf(queue);
    const processor = this._byQueue.get(`${connection}/${name}`);
    if (processor !== undefined) {
      return processor.deliver(jobs);
    }
    if (this._isStopped) {
      // A shutdown: the platform delivers the jobs again, to this pod's successor.
      return jobs.map(() => ({
        isOk: false,
        error: new QueueWorkerStoppedError({ connection, driver: found.tech, name }),
        isFinal: false,
      }));
    }
    throw new DeveloperError('leyyo.queue.no-push-worker', `No worker runs the jobs of ${name}`, {
      queue: name,
      connection,
      driver: found.tech,
      hint: 'workers.deliver(...) hands a job to the @OnJob method of its queue on its connection, mounted at the start; none is mounted for this queue here.',
      fix: `Add an @OnJob('${name}') method to a @Worker class of the application (on connection ${connection}), and mount the workers with mode push: workers.useMode('push') before the start.`,
    });
  }

  async stop(): Promise<void> {
    this._isStopped = true;
    this._waiting.length = 0;
    this._held.length = 0;
    this._unattached = [];
    this._prepared = undefined;
    const running = this._processors.splice(0);
    this._byQueue.clear();
    this._owners.clear();
    await Promise.allSettled(running.map((p) => p.stop()));
  }

  list(): Processor[] {
    return [...this._processors];
  }

  $testReset(): void {
    this._processors.length = 0;
    this._byQueue.clear();
    this._mode = 'pull';
    this._isStopped = false;
    this._owners.clear();
    this._waiting.length = 0;
    this._held.length = 0;
    this._prepared = undefined;
    this._lazy.clear();
    this._isPrepared = false;
    this._unattached = [];
  }

  /** Whether the error is of an optional connection that is down; its workers wait for it then. */
  private _isDown(connection: string, e: unknown): boolean {
    const state = connections.find('queue', connection);
    return e instanceof QueueUnavailableError && state !== undefined && !state.isRequired;
  }

  /** Keeps a started worker, findable by its queue for `deliver`. */
  private _add(key: string, processor: Processor): void {
    this._processors.push(processor);
    this._byQueue.set(key, processor);
  }

  /** @throws {DeveloperError} `leyyo.queue.invalid-options` for a mode that is not pull or push. */
  private _checkMode(mode: DeliveryMode): DeliveryMode {
    if (!(DeliveryModeItems as readonly string[]).includes(mode)) {
      throw new DeveloperError('leyyo.queue.invalid-options', "A mode is 'pull' or 'push'", {
        option: 'mode',
        value: mode,
        hint: 'pull starts a worker of the driver per @OnJob method; push starts none and takes the jobs a platform hands over through workers.deliver(...).',
        fix: "Give 'pull' (the default) or 'push': workers.useMode('push').",
      });
    }
    return mode;
  }

  /**
   * Compiles the `@OnJob` methods of a worker class into their entries, checking that each queue
   * has one worker method per connection (`owners`, filled here); with the name of its connection.
   */
  private _compile(
    cls: AnyClass,
    compile: CompileOptions,
    mode: DeliveryMode,
    owners: Map<string, string>,
  ): { connection: string; entries: WaitingWorker[] } {
    const [host] = registry.decoratorsOf(cls, { def: workerDef });
    const options = (host?.options as WorkerOptions | undefined) ?? {};
    const connection = options.connection ?? QUEUE_DEFAULT_NAME;
    const entries: WaitingWorker[] = [];
    for (const entry of registry.decoratorsOf(cls, { def: onJobDef })) {
      const member = entry.member ?? '';
      const spec = entry.options as OnJobSpec;
      const name = messagingPolicyTool.nameOf(spec.queue);
      const key = `${connection}/${name}`;
      const target = `${cls.name}.${member}`;
      this._own(owners, key, name, target);
      const plan = compileHandler(cls, member, { ...compile, joinScope: true });
      entries.push({
        cls: cls.name,
        target,
        connection,
        key,
        options: {
          queue: spec.queue,
          handler: (job) => this._handle(plan, job),
          mode,
          ...(spec.concurrency === undefined ? {} : { concurrency: spec.concurrency }),
        },
      });
    }
    return { connection, entries };
  }

  /**
   * The worker methods of a lazy worker from its declaration, importing nothing: each handler
   * loads the class on the first job (once; a failed load fails that try and the next one loads
   * again). Each queue gets one worker method per connection (`owners`, filled here).
   */
  private _prepareLazy(
    fqn: string,
    declared: LazyWorker,
    mode: DeliveryMode,
    owners: Map<string, string>,
  ): { connection: string; entries: WaitingWorker[] } {
    const { options, host } = declared;
    const container = declared.compile.container;
    const connection = options.connection ?? QUEUE_DEFAULT_NAME;
    const entries: WaitingWorker[] = [];
    for (const target of options.queues) {
      const name = messagingPolicyTool.nameOf(target);
      const concurrency = declared.concurrencies?.get(name) ?? options.concurrency;
      const key = `${connection}/${name}`;
      this._own(owners, key, name, fqn);
      entries.push({
        cls: fqn,
        target: fqn,
        connection,
        key,
        options: {
          queue: target,
          handler: async (job) => {
            if (declared.isolated !== undefined) {
              await this._runIsolated(declared.isolated, name, job);
              return;
            }
            const loaded = await host.load(container === undefined ? {} : { container });
            const plan = loaded.plans.get(name);
            if (plan === undefined) {
              // Only for a stale record: a queue it started that its class no longer runs. The try
              // fails, retried and then `failed`, instead of the job being done unrun.
              throw new DeveloperError(
                'leyyo.queue.lazy-queues-mismatch',
                `The class of the lazy worker ${fqn} runs no ${name}`,
                {
                  worker: fqn,
                  queue: name,
                  hint: 'The worker started at start with the queues of its record; its class, loaded since, has no @OnJob method of this one, so leyyo extract was not run after the class changed.',
                  fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again; the failed jobs can be retried then.',
                },
              );
            }
            await this._handle(plan, job);
          },
          mode,
          ...(concurrency === undefined ? {} : { concurrency }),
        },
      });
    }
    return { connection, entries };
  }

  /**
   * The declaration of a lazy worker through `lazyHost` of `@leyyo/core`, with the queue's errors.
   * @throws {DeveloperError} `leyyo.queue.invalid-worker` for a malformed FQN.
   */
  private _lazyHost(entry: LazyEntryLike): LazyHost<CompiledWorker> {
    return lazyHost<CompiledWorker>(entry, {
      errors: {
        invalid: (worker) =>
          new DeveloperError(
            'leyyo.queue.invalid-worker',
            `Invalid FQN of a lazy worker: ${worker}`,
            {
              worker,
              hint: 'A lazy worker is known by the FQN of its class, the entry of a unit that imports its file; the FQN is a dotted name.',
              fix: "workers.lazy('velo.reports.ReportWorker', { queues: ['reports.build-report'] }), with @Fqn('velo.reports.ReportWorker') on the class.",
            },
          ),
        unlisted: (worker) =>
          setupError(
            'leyyo.queue.lazy-without-unit',
            `The lazy worker ${worker} is the entry of no unit`,
            {
              worker,
              hint: 'A lazy worker is imported through the catalog of @leyyo/core, which finds its file by the entry of a unit; no defined unit lists the FQN.',
              fix: `defineUnit('velo.reports.ReportsUnit', { entries: { '${worker}': () => import('./report.worker.ts') } });\nand check both FQNs for a typo.`,
            },
          ),
        loadFailed: (e, worker) =>
          DeveloperError.from(e, `The lazy worker ${worker} could not be loaded`, {
            $code: 'leyyo.queue.lazy-load-failed',
            worker,
            hint: 'A lazy worker is imported through the entry of its unit when its first job comes; the import failed (a missing module, an error at its top level, a dependency of the unit). The job is tried again and stays failed once its retries are used up, like any failure.',
            fix: `Check the entry of ${worker} in its unit: entries: { '${worker}': () => import('./report.worker.ts') }, and that the module loads on its own.`,
          }),
      },
      prepare: (target, worker) => this._compileLazy(target, worker),
      onLoaded: (_loaded, loadMs) => {
        log.info('lazy worker loaded', { worker: lazyFqnOf(entry), loadMs });
      },
    });
  }

  /**
   * Checks that the class the catalog gave for a lazy worker is a worker for its declared queues,
   * and compiles it.
   * @throws {DeveloperError} `leyyo.queue.lazy-not-a-worker`, `leyyo.queue.lazy-declared-twice`,
   * `leyyo.queue.lazy-queues-mismatch`, and the checks of `compileHandler`.
   */
  private _compileLazy(target: object, fqn: string): CompiledWorker {
    const declared = this._lazy.get(fqn);
    const cls = target as AnyClass;
    if (typeof target !== 'function' || !registry.has(cls, workerDef) || declared === undefined) {
      throw new DeveloperError(
        'leyyo.queue.lazy-not-a-worker',
        `The lazy worker ${fqn} is not a class of @Worker`,
        {
          worker: fqn,
          hint: 'The FQN of a lazy worker names its worker class; the catalog gave a target with that FQN which is no worker.',
          fix: `@Fqn('${fqn}')\n@Worker()\nexport class ReportWorker { @OnJob('reports.build-report') async build(data: BuildReportDto) { ... } }`,
        },
      );
    }
    if (declared.isRecorded) {
      // The class keeps the declaration: compared with its record, a stale one is a warning.
      lazyRecords.verify(fqn, this._recordDataOf(cls));
    } else {
      this._checkLazyClass(cls, fqn);
    }
    const plans = new Map<string, HandlerPlan>();
    const owners = new Map<string, string>();
    for (const entry of registry.decoratorsOf(cls, { def: onJobDef })) {
      const member = entry.member ?? '';
      const name = messagingPolicyTool.nameOf((entry.options as OnJobSpec).queue);
      this._own(owners, name, name, `${fqn}.${member}`);
      plans.set(name, compileHandler(cls, member, { ...declared.compile, joinScope: true }));
    }
    if (declared.isRecorded) {
      return { plans };
    }
    const declaredQueues = declared.options.queues.map((q) => messagingPolicyTool.nameOf(q));
    const unhandled = declaredQueues.filter((q) => !plans.has(q));
    const undeclared = [...plans.keys()].filter((q) => !declaredQueues.includes(q));
    if (unhandled.length > 0 || undeclared.length > 0) {
      throw new DeveloperError(
        'leyyo.queue.lazy-queues-mismatch',
        `The queues of the lazy worker ${fqn} differ from the @OnJob methods of its class`,
        {
          worker: fqn,
          unhandled,
          undeclared,
          hint: 'A lazy worker starts at start with the queues of workers.lazy, before its class is loaded; each of them needs an @OnJob method, and a method of another queue would never get a job.',
          fix: `Declare exactly the queues of its @OnJob methods: workers.lazy('${fqn}', { queues: [...] }).`,
        },
      );
    }
    return { plans };
  }

  /**
   * A lazy worker from the record of its `@Lazy()` class: the options of its `@Worker` and the
   * queues of its `@OnJob` methods with their concurrency, as `leyyo extract` read them and as `@OnJob`
   * reads its arguments (with its checks).
   * @throws {DeveloperError} `leyyo.queue.no-queues` for a record without a queue,
   * `leyyo.queue.invalid-options` for a concurrency that is no positive integer.
   */
  private _fromRecord(record: LazyRecord): LazyWorker {
    // The record holds what the decorators were given; the area knows its shape.
    const data = record.data as Partial<LazyHostData>;
    const specs = (data.methods ?? []).map((m) =>
      onJobDef.resolveOptions(
        onJobSpecOf(...(m.args as [MessagingTarget, { concurrency?: number }?])),
      ),
    );
    if (specs.length === 0) {
      throw new DeveloperError(
        'leyyo.queue.no-queues',
        `The record of the lazy worker ${record.fqn} has no queue`,
        {
          worker: record.fqn,
          file: record.file,
          hint: 'A lazy worker starts at start with the queues of the @OnJob methods its record lists, before its class is loaded; without one it would never run.',
          fix: 'Give the class an @OnJob method and run leyyo extract; never edit src/leyyo/gen/lazy.ts by hand.',
        },
      );
    }
    const concurrencies = new Map<string, number>();
    for (const spec of specs) {
      if (spec.concurrency !== undefined) {
        concurrencies.set(messagingPolicyTool.nameOf(spec.queue), spec.concurrency);
      }
    }
    return {
      options: {
        ...(data.options as WorkerOptions | undefined),
        queues: specs.map((s) => s.queue),
      },
      host: this._lazyHost(record.fqn),
      isRecorded: true,
      concurrencies,
      compile: {},
      // The core registers an isolated record only with its URL.
      ...(record.isolated === true && record.url !== undefined
        ? { isolated: { fqn: record.fqn, url: record.url } }
        : {}),
    };
  }

  /**
   * The declaration of a worker class in the shape of its record, so `lazyRecords.verify` compares
   * the two: built by `lazyRecords.hostDataOf`, in the order of `leyyo extract`.
   */
  private _recordDataOf(cls: AnyClass): LazyHostData {
    return lazyRecords.hostDataOf(cls, { host: workerDef, method: onJobDef });
  }

  /**
   * Refuses a worker that takes its messages on a connection of the request scope: it holds its
   * consumer open for the life of the process, a client of that scope lives for one request.
   * @throws {DeveloperError} `leyyo.queue.request-inbound`.
   */
  private _checkScope(name: string, connection: string): void {
    if (queues.get(connection).connectionScope !== 'request') {
      return;
    }
    throw new DeveloperError(
      'leyyo.queue.request-inbound',
      `The worker ${name} takes its messages on ${connection}, which opens a client per request`,
      {
        connection,
        worker: name,
        hint: 'A worker holds its consumer open for the life of the process; a connection of the request scope closes its client with each request, so the consumer would close with it.',
        fix: `Mount the worker on a connection of the process scope (leave connectionScope out of ${connection}), or run its jobs with mode: 'push'.`,
      },
    );
  }

  /**
   * A lazy worker's class declares nothing on `@Worker` or `@OnJob`: the declaration is
   * `workers.lazy` (one source).
   * @throws {DeveloperError} `leyyo.queue.lazy-declared-twice`.
   */
  private _checkLazyClass(cls: AnyClass, fqn: string): void {
    const [host] = registry.decoratorsOf(cls, { def: workerDef });
    const options = new Set(Object.keys((host?.options as WorkerOptions | undefined) ?? {}));
    for (const entry of registry.decoratorsOf(cls, { def: onJobDef })) {
      for (const key of Object.keys(entry.options as OnJobSpec)) {
        if (key !== 'queue') {
          options.add(key);
        }
      }
    }
    if (options.size === 0) {
      return;
    }
    throw new DeveloperError(
      'leyyo.queue.lazy-declared-twice',
      `The lazy worker ${fqn} declares ${[...options].join(', ')} on its class too`,
      {
        worker: fqn,
        options: [...options],
        hint: 'A lazy worker has one declaration, workers.lazy(entry, options), read at start without importing the class; options on @Worker or @OnJob would be a second source, unknown until it is loaded.',
        fix: `Move the options into workers.lazy('${fqn}', { ... }) and leave @Worker() and @OnJob(queue) on the class without them.`,
      },
    );
  }

  /**
   * Makes `target` the one worker method of the queue `name` under `key` (`<connection>/<queue>`).
   * @throws {DeveloperError} `leyyo.queue.duplicate-queue` when another one runs it.
   */
  private _own(owners: Map<string, string>, key: string, name: string, target: string): void {
    const other = owners.get(key);
    if (other !== undefined) {
      throw new DeveloperError(
        'leyyo.queue.duplicate-queue',
        `${name} is run by both ${other} and ${target}`,
        {
          queue: name,
          targets: [other, target],
          hint: 'A queue has one worker method per connection in a process, so every job reaches one handler.',
          fix: `Keep one @OnJob('${name}') method, or move the other to another queue or to another connection (@Worker({ connection: 'other' })).`,
        },
      );
    }
    owners.set(key, target);
  }

  /** Starts one worker method, or keeps it waiting while its optional connection is down. */
  private async _mountOne(entry: WaitingWorker): Promise<void> {
    const connection = connections.find('queue', entry.connection);
    // An optional connection that is down: the worker starts once it is back. A pushed worker
    // takes nothing from the connection, so it starts at once.
    if (
      entry.options.mode !== 'push' &&
      connection !== undefined &&
      !connection.isRequired &&
      !connection.isUp
    ) {
      this._waiting.push(entry);
      return;
    }
    try {
      this._add(entry.key, await queues.get(entry.connection).process(entry.options));
    } catch (e) {
      if (!this._isDown(entry.connection, e)) {
        throw e;
      }
      this._waiting.push(entry);
    }
  }

  /**
   * Runs a job of an isolated worker in a worker thread of its own (`isolated.run` through the
   * invoker `leyyo.queue.job`), in the event context the connection opened, which the worker
   * thread takes over: the job's signal aborts it, its progress comes back as notices. Its error
   * is revived as its class and thrown, so the connection tries the job again.
   */
  private async _runIsolated(target: IsolatedTarget, queue: string, job: Job): Promise<void> {
    const { signal } = job;
    const carried: IsolatedJob = {
      queue: job.queue,
      id: job.id,
      data: job.data,
      dataVersion: job.dataVersion,
      headers: job.headers,
      attempt: job.attempt,
    };
    // Only the timeout and a lost lease end the call; a stop is told to the worker thread, whose
    // method may finish early, as one that is loaded here (common-t2228).
    const cut = callSignal.signal;
    await isolated.run(target, queue, [carried], {
      invoker: JOB_INVOKER,
      ...(cut === undefined ? { signal } : { signal: cut, stopSignal: signal }),
      onNotice: (value) => {
        job.progress((value as IsolatedJobNotice).progress).catch((e: unknown) => {
          log.warn('the progress of an isolated job was not saved', e, {
            worker: target.fqn,
            queue,
            jobId: job.id,
          });
        });
      },
    });
  }

  /**
   * In the worker thread of an isolated worker: compiles the `@OnJob` method of `queue` of the
   * class and runs the job, as the main thread runs a job of a worker it loaded.
   * @throws {DeveloperError} `leyyo.queue.lazy-not-a-worker`, `leyyo.queue.lazy-queues-mismatch`;
   * the error of the job.
   */
  async runIsolated(cls: AnyClass, queue: string, carried: IsolatedJob): Promise<void> {
    const fqn = nameOf(cls);
    if (!registry.has(cls, workerDef)) {
      throw new DeveloperError(
        'leyyo.queue.lazy-not-a-worker',
        `The isolated worker ${fqn} is not a class of @Worker`,
        {
          worker: fqn,
          hint: 'The record of an isolated worker names its class by FQN; the worker thread loaded a class with that FQN which is no worker.',
          fix: `@Fqn('${fqn}')\n@Lazy()\n@Isolated()\n@Worker()\nexport class ReportWorker { @OnJob('reports.build-report') async build(data: BuildReportDto) { ... } }`,
        },
      );
    }
    const entry = registry
      .decoratorsOf(cls, { def: onJobDef })
      .find((e) => messagingPolicyTool.nameOf((e.options as OnJobSpec).queue) === queue);
    if (entry === undefined) {
      throw new DeveloperError(
        'leyyo.queue.lazy-queues-mismatch',
        `The class of the isolated worker ${fqn} runs no ${queue}`,
        {
          worker: fqn,
          queue,
          hint: 'The worker started at start with the queues of its record; its class has no @OnJob method of this one, so leyyo extract was not run after the class changed.',
          fix: 'Run leyyo extract (npm run dev keeps it fresh) and start again; the failed jobs can be retried then.',
        },
      );
    }
    const plan = compileHandler(cls, entry.member ?? '', { joinScope: true });
    const job: Job = {
      ...carried,
      signal: isolated.signal ?? new AbortController().signal,
      progress: (percent) => {
        isolated.notify({ progress: percent } satisfies IsolatedJobNotice);
        return Promise.resolve();
      },
    };
    await this._handle(plan, job);
  }

  /** Runs the method; an error result is thrown, so the connection tries the job again. */
  private async _handle(plan: HandlerPlan, job: Job): Promise<void> {
    // The plan joins the event context the connection opened, with its correlation id and
    // messaging fields; the job itself stays in the handler context (ctx.6.2). Its headers are the
    // caller's request (`CALL_REQUEST`), as a broker message's are, so middleware that reads the
    // request (`@Authenticate`, `@Idempotent`) reads what the dispatcher sent.
    const request = {
      headers: Object.fromEntries(
        Object.entries(job.headers).map(([name, value]) => [name.toLowerCase(), value]),
      ),
      query: {},
    };
    // The one the connection set for the job, read before the plan sets its own: aborted at the
    // job's timeout and for a lost lease, not when the worker stops. In a worker thread it is the
    // core's, cut for the same reasons.
    const cut = callSignal.signal;
    const result = await plan.invoke(job.data, (ctx) => {
      ctx.setLocal(QUEUE_JOB, job);
      ctx.setLocal(CALL_REQUEST, request);
      if (cut !== undefined) {
        ctx.$leyyo.follow(cut);
      }
    });
    if (!result.ok) {
      throw result.error;
    }
  }
}

const workersImpl = new WorkerPoolImpl();
/** The workers of the process. */
export const workers: WorkerPool = workersImpl;

// The worker thread of an isolated worker imports this package with the class (its `@Worker`), so
// the invoker that runs its jobs is there.
isolated.$leyyo.defineInvoker(JOB_INVOKER, (cls, queue, args) =>
  workersImpl.runIsolated(cls, queue, args[0] as IsolatedJob),
);

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.queue.workers', () => {
  workers.$testReset();
});
