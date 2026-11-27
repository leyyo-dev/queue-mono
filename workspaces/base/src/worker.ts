import {
  builtin,
  compileHandler,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  logger,
  messagingPolicyTool,
  registry,
  stereotypes,
  token,
  type AnyClass,
  type CompileOptions,
  type HandlerPlan,
  type MessagingTarget,
  testResets,
} from '@leyyo/core';
import type { Job, JobOutcome, ProcessOptions, Processor, WireReceived } from './base.ts';
import { DeliveryModeItems, type DeliveryMode } from './delivery-mode.ts';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { QueueWorkerStoppedError } from './errors/queue-worker-stopped.error.ts';
import { queues } from './pool.ts';

const log = logger.named('leyyo.queue.WorkerPool');

/**
 * A compiled worker method: prepared for `mount`, held back until `start`, or waiting for its
 * optional connection that is down.
 */
interface WaitingWorker {
  /** The worker class. */
  readonly cls: string;
  readonly target: string;
  readonly connection: string;
  /** `<connection>/<queue>`. */
  readonly key: string;
  readonly options: ProcessOptions;
}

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

/** The job a worker method runs: `ctx.get(QUEUE_JOB)` for its id, attempt, headers and progress. */
export const QUEUE_JOB = token<Job>('leyyo.queue.QueueJob');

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

const workerDef = builtin('leyyo.queue.Worker', () =>
  defineHost<WorkerOptions | undefined>({
    fqn: 'leyyo.queue.Worker',
    context: 'event',
    stereotype: 'worker',
  }),
);

const onJobDef = builtin('leyyo.queue.OnJob', () =>
  defineEndpoint<OnJobSpec>({
    fqn: 'leyyo.queue.OnJob',
    context: 'event',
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

/**
 * A method of a `@Worker` that runs the jobs of a queue. The data goes through `@Input` first;
 * data that does not pass it fails the job at once, without retries.
 * The queue may be given by its policy (`MessagingPolicy` of `@leyyo/core`):
 * `@OnJob(SendWelcome)`; a service outside its readers is refused at bootstrap.
 */
export const OnJob = onJobDef.factory(
  (queue: MessagingTarget, options: { concurrency?: number } = {}) =>
    onJobDef.decorate({ ...options, queue }),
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
   * @throws {DeveloperError} `leyyo.queue.duplicate-queue`, `leyyo.queue.not-found`,
   * `leyyo.queue.invalid-options`, `leyyo.core.connections.inbound-on-outbound` for a worker of an
   * outbound driver, and the checks of `compileHandler`.
   */
  prepare(options?: WorkerMountOptions): void;
  /**
   * Starts each prepared worker method with its queue (`prepare` runs first, with these options,
   * when nothing was prepared). A worker of an optional connection that is down waits for it
   * (`mountWaiting`). `QueueHost` calls it at bootstrap.
   * @throws {DeveloperError} the checks of `prepare` and of `process`.
   */
  mount(options?: WorkerMountOptions): Promise<void>;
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
   * Starts the workers of an optional connection that was down when they were mounted;
   * `QueueHost` calls it once the connection is back. A worker whose connection is still down
   * keeps waiting.
   */
  mountWaiting(connection: string): Promise<void>;
  /**
   * Sets how the next `mount` starts the workers when its options say nothing: `push` where a
   * platform hands the jobs over (an edge queue consumer, a function triggered by a queue), so
   * `QueueHost` mounts them that way at bootstrap. Call it before the start; workers mounted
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

  get mode(): DeliveryMode {
    return this._mode;
  }

  useMode(mode: DeliveryMode): void {
    this._mode = this._checkMode(mode);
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
    const prepared: WaitingWorker[] = [];
    const held: WaitingWorker[] = [];
    for (const cls of workers) {
      const { queue, entries } = this._compile(cls, compile, mode, owners);
      const connection = connections.find('queue', queue);
      // The class runs the jobs of the connection (`usedBy` of /infra/ready). A pushed worker
      // takes nothing from it, so it opens nothing at start and is never held back; nor does a
      // class without a worker method.
      if (mode === 'push' || entries.length === 0) {
        connection?.use(cls.name);
        prepared.push(...entries);
      } else if (queues.get(queue).$leyyo.isListening()) {
        connection?.use(cls.name, 'inbound');
        prepared.push(...entries);
      } else {
        connection?.assertInbound(cls.name);
        connection?.use(cls.name);
        held.push(...entries);
      }
    }
    this._owners = owners;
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
    this._prepared = prepared;
  }

  async mount(options: WorkerMountOptions = {}): Promise<void> {
    if (this._prepared === undefined) {
      this.prepare(options);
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
    for (const entry of this._waiting.filter((w) => w.connection === connection)) {
      try {
        const processor = await queues.get(connection).process(entry.options);
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        this._add(entry.key, processor);
      } catch (e) {
        if (this._isDown(connection, e)) {
          // Down again: the connection is tried again in the background and comes back here.
          return;
        }
        this._waiting.splice(this._waiting.indexOf(entry), 1);
        log.error('a worker could not start', e, { connection, worker: entry.target });
      }
    }
  }

  async deliver(
    queue: MessagingTarget,
    jobs: readonly WireReceived[],
    options: WorkerDeliverOptions = {},
  ): Promise<JobOutcome[]> {
    const connection = queues.get(options.connection).name;
    const name = messagingPolicyTool.nameOf(queue);
    const processor = this._byQueue.get(`${connection}/${name}`);
    if (processor !== undefined) {
      return processor.deliver(jobs);
    }
    if (this._isStopped) {
      // A shutdown: the platform delivers the jobs again, to this pod's successor.
      return jobs.map(() => ({
        isOk: false,
        error: new QueueWorkerStoppedError({ queue: connection, name }),
        isFinal: false,
      }));
    }
    throw new DeveloperError('leyyo.queue.no-push-worker', `No worker runs the jobs of ${name}`, {
      queue: name,
      connection,
      hint: 'workers.deliver(...) hands a job to the @OnJob method of its queue on its connection, mounted at the start; none is mounted for this queue here.',
      fix: `Add an @OnJob('${name}') method to a @Worker class of the application (on connection ${connection}), and mount the workers with mode push: workers.useMode('push') before the start.`,
    });
  }

  async stop(): Promise<void> {
    this._isStopped = true;
    this._waiting.length = 0;
    this._held.length = 0;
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
  ): { queue: string; entries: WaitingWorker[] } {
    const [host] = registry.decoratorsOf(cls, { def: workerDef });
    const options = (host?.options as WorkerOptions | undefined) ?? {};
    const queue = queues.get(options.connection);
    const entries: WaitingWorker[] = [];
    for (const entry of registry.decoratorsOf(cls, { def: onJobDef })) {
      const member = entry.member ?? '';
      const spec = entry.options as OnJobSpec;
      const name = messagingPolicyTool.nameOf(spec.queue);
      const key = `${queue.name}/${name}`;
      const target = `${cls.name}.${member}`;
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
      const plan = compileHandler(cls, member, { ...compile, joinScope: true });
      entries.push({
        cls: cls.name,
        target,
        connection: queue.name,
        key,
        options: {
          queue: spec.queue,
          handler: (job) => this._handle(plan, job),
          mode,
          ...(spec.concurrency === undefined ? {} : { concurrency: spec.concurrency }),
        },
      });
    }
    return { queue: queue.name, entries };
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

  /** Runs the method; an error result is thrown, so the connection tries the job again. */
  private async _handle(plan: HandlerPlan, job: Job): Promise<void> {
    // The plan joins the event context the connection opened, with its correlation id and
    // messaging fields; the job itself stays in the handler context (ctx.6.2).
    const result = await plan.invoke(job.data, (ctx) => {
      ctx.setLocal(QUEUE_JOB, job);
    });
    if (!result.ok) {
      throw result.error;
    }
  }
}

/** The workers of the process. */
export const workers: WorkerPool = new WorkerPoolImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.queue.workers', () => {
  workers.$testReset();
});
