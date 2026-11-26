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

/** A worker method of an optional connection that is down, started once the connection is back. */
interface WaitingWorker {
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
   * Compiles the worker methods and starts each with its queue. `QueueHost` calls it at bootstrap.
   * @throws {DeveloperError} `leyyo.queue.duplicate-queue`, `leyyo.queue.not-found`, the checks of
   * `process` and of `compileHandler`.
   */
  mount(options?: WorkerMountOptions): Promise<void>;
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
  /** Only for tests: forgets the workers and the waiting ones without stopping them, and the mode. */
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
  private readonly _owners = new Map<string, string>();
  private readonly _waiting: WaitingWorker[] = [];

  get mode(): DeliveryMode {
    return this._mode;
  }

  useMode(mode: DeliveryMode): void {
    this._mode = this._checkMode(mode);
  }

  async mount(options: WorkerMountOptions = {}): Promise<void> {
    const {
      container = globalContainer,
      workers = container.classesBy(workerDef),
      mode = this._mode,
      ...given
    } = options;
    const compile = { ...given, container };
    this._checkMode(mode);
    this._isStopped = false;
    try {
      for (const cls of workers) {
        await this._start(cls, compile, mode);
      }
    } catch (e) {
      await this.stop();
      throw e;
    }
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

  private async _start(cls: AnyClass, compile: CompileOptions, mode: DeliveryMode): Promise<void> {
    const [host] = registry.decoratorsOf(cls, { def: workerDef });
    const options = (host?.options as WorkerOptions | undefined) ?? {};
    const queue = queues.get(options.connection);
    // The class runs the jobs of the connection (`usedBy` of /infra/ready).
    const connection = connections.find('queue', queue.name);
    connection?.use(cls.name);
    const methods: { plan: HandlerPlan; spec: OnJobSpec; target: string }[] = [];
    for (const entry of registry.decoratorsOf(cls, { def: onJobDef })) {
      const member = entry.member ?? '';
      const spec = entry.options as OnJobSpec;
      const name = messagingPolicyTool.nameOf(spec.queue);
      const key = `${queue.name}/${name}`;
      const target = `${cls.name}.${member}`;
      const other = this._owners.get(key);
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
      this._owners.set(key, target);
      methods.push({
        plan: compileHandler(cls, member, { ...compile, joinScope: true }),
        spec,
        target,
      });
    }
    for (const { plan, spec, target } of methods) {
      const entry: WaitingWorker = {
        target,
        connection: queue.name,
        key: `${queue.name}/${messagingPolicyTool.nameOf(spec.queue)}`,
        options: {
          queue: spec.queue,
          handler: (job) => this._handle(plan, job),
          mode,
          ...(spec.concurrency === undefined ? {} : { concurrency: spec.concurrency }),
        },
      };
      // An optional connection that is down: the worker starts once it is back. A pushed worker
      // takes nothing from the connection, so it starts at once.
      if (
        mode === 'pull' &&
        connection !== undefined &&
        !connection.isRequired &&
        !connection.isUp
      ) {
        this._waiting.push(entry);
        continue;
      }
      try {
        this._add(entry.key, await queue.process(entry.options));
      } catch (e) {
        if (!this._isDown(queue.name, e)) {
          throw e;
        }
        this._waiting.push(entry);
      }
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
