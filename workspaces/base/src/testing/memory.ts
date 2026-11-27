import {
  QueueBase,
  QueueSetup,
  type JobInfo,
  type JobState,
  type QueueOptions,
  type QueueSettings,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';

/** A job `QueueMemory` keeps, with what happened to it so far. */
export interface MemoryJob {
  readonly queue: string;
  readonly id: string;
  readonly wire: WireJob;
  state: JobState;
  attempts: number;
  progress?: number;
}

/** The options of a memory queue: only how failed jobs are tried again. */
export type QueueMemoryOptions = QueueOptions;

/** What `QueueMemory` keeps: every job added, by its id. */
export type MemoryJobs = Map<string, MemoryJob>;

/** A worker of the memory queue. */
interface MemoryWorker {
  readonly options: WireProcessOptions;
  readonly running: Set<Promise<void>>;
  isStopped: boolean;
  /** Set by `$testEnd`: the worker ended by itself. */
  hasEnded?: boolean;
}

/**
 * A job queue in the process's memory, for tests of code that adds or runs jobs:
 * `QueueMemory.create().configure({}).attach()`. It behaves as a server would: one worker per job, priorities,
 * delays, retries with their waits, and `failed` after the last try; `native` keeps every job for
 * assertions. It has no config: `.configure(...)` takes only options.
 */
export class QueueMemory extends QueueBase<MemoryJobs> {
  /** Opens at start unless `eager: false` (or the area's `_EAGER` key) says otherwise. */
  static override defaultEager = true;

  private readonly _jobs: MemoryJobs = new Map();
  private readonly _waiting = new Map<string, MemoryJob[]>();
  private readonly _workers = new Map<string, Set<MemoryWorker>>();
  private readonly _timers = new Set<NodeJS.Timeout>();
  // The waits before a retry, each with the end `drain` waits for.
  private readonly _retryWaits = new Map<
    NodeJS.Timeout,
    { done: Promise<void>; end: () => void }
  >();
  // `<queue> <key>` → the id of the unfinished job that holds the key.
  private readonly _keys = new Map<string, string>();
  // The timer of each delayed job, so a cancel stops it.
  private readonly _timerOf = new Map<string, NodeJS.Timeout>();
  private _sequence = 0;
  private _isConnected = false;

  /** A memory queue takes a waiting or delayed job out (`cancel`). */
  override readonly hasCancel: boolean = true;
  /** The longest wait of a timer of Node.js (2^31 - 1 ms, about 24.8 days); a longer one fires at once. */
  override readonly maxDelayMs: number | undefined = 2_147_483_647;

  /** The setup of a memory queue. */
  static create(name?: string): QueueSetup<QueueMemory, QueueMemoryOptions> {
    return new QueueSetup<QueueMemory, QueueMemoryOptions>(
      name,
      (settings, n) => new QueueMemory(n, settings),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueMemoryOptions, QueueMemoryOptions>,
  ) {
    super('memory', name, settings);
  }

  /**
   * Every job added, by its id.
   * @throws {DeveloperError} `leyyo.queue.not-open` while the connection is not open.
   */
  get native(): MemoryJobs {
    return this.assertOpen(this._isConnected ? this._jobs : undefined, 'memory');
  }

  /** Whether the connection is open. */
  get isConnected(): boolean {
    return this._isConnected;
  }

  /**
   * Only for tests: ends the workers of a queue as if their loops failed, so they take no more
   * jobs and tell they are no longer running (`WireProcessor.isRunning`).
   */
  $testEnd(queue: string): void {
    for (const worker of this._workers.get(queue) ?? []) {
      worker.isStopped = true;
      worker.hasEnded = true;
    }
  }

  /**
   * Waits until every job added so far is handled: none runs, and none waits for a retry; a job
   * whose queue has no worker, or that waits for its own `delayMs`, is not waited for. The
   * counterpart of `drain()` of `BrokerMemory`.
   */
  async drain(): Promise<void> {
    for (;;) {
      const running = [...this._workers.values()].flatMap((list) =>
        [...list].flatMap((worker) => [...worker.running]),
      );
      const waits = [...this._retryWaits.values()].map((w) => w.done);
      if (running.length === 0 && waits.length === 0) {
        return;
      }
      await Promise.all([...running, ...waits]);
    }
  }

  /** Opens the connection. */
  protected open(): Promise<void> {
    this._isConnected = true;
    return Promise.resolve();
  }

  protected disconnect(): Promise<void> {
    this._isConnected = false;
    for (const timer of this._timers) {
      clearTimeout(timer);
    }
    this._timers.clear();
    this._timerOf.clear();
    for (const wait of this._retryWaits.values()) {
      wait.end();
    }
    this._retryWaits.clear();
    this._workers.clear();
    this._keys.clear();
    return Promise.resolve();
  }

  protected sendPing(): Promise<void> {
    return Promise.resolve();
  }

  protected enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const ids = jobs.map((wire) => {
      const held = wire.key === undefined ? undefined : this._keys.get(`${queue} ${wire.key}`);
      if (held !== undefined) {
        return held;
      }
      this._sequence++;
      const job: MemoryJob = {
        queue,
        id: String(this._sequence),
        wire,
        state: 'delayed',
        attempts: 0,
      };
      this._jobs.set(job.id, job);
      if (wire.key !== undefined) {
        this._keys.set(`${queue} ${wire.key}`, job.id);
      }
      this._later(job, wire.delayMs);
      return job.id;
    });
    return Promise.resolve(ids);
  }

  protected readJob(queue: string, id: string): Promise<JobInfo | undefined> {
    const job = this._jobs.get(id);
    if (job?.queue !== queue) {
      return Promise.resolve(undefined);
    }
    return Promise.resolve({
      queue,
      id,
      state: job.state,
      attempts: job.attempts,
      ...(job.progress === undefined ? {} : { progress: job.progress }),
    });
  }

  protected work(options: WireProcessOptions): Promise<WireProcessor> {
    const worker: MemoryWorker = { options, running: new Set(), isStopped: false };
    const list = this._workers.get(options.queue) ?? new Set();
    list.add(worker);
    this._workers.set(options.queue, list);
    this._pump(options.queue);
    return Promise.resolve({
      isRunning: () => worker.hasEnded !== true,
      // The jobs of the queue waiting for a worker; nothing to ask in memory.
      waiting: () => Promise.resolve(this._waiting.get(options.queue)?.length ?? 0),
      stop: async () => {
        worker.isStopped = true;
        this._workers.get(options.queue)?.delete(worker);
        await Promise.all(worker.running);
      },
    });
  }

  /** Removes a job that waits or is delayed; one that runs or ended stays. */
  protected override cancelJob(queue: string, id: string): Promise<boolean> {
    const job = this._jobs.get(id);
    if (job?.queue !== queue || (job.state !== 'waiting' && job.state !== 'delayed')) {
      return Promise.resolve(false);
    }
    const timer = this._timerOf.get(id);
    if (timer !== undefined) {
      clearTimeout(timer);
      this._timers.delete(timer);
      this._timerOf.delete(id);
      this._retryWaits.get(timer)?.end();
      this._retryWaits.delete(timer);
    }
    const waiting = this._waiting.get(queue) ?? [];
    const index = waiting.indexOf(job);
    if (index !== -1) {
      waiting.splice(index, 1);
    }
    this._jobs.delete(id);
    this._release(job);
    return Promise.resolve(true);
  }

  /** Makes the job waiting after `delayMs`, at once when it is 0. */
  private _later(job: MemoryJob, delayMs: number, isRetry = false): void {
    if (delayMs === 0) {
      this._ready(job);
      return;
    }
    job.state = 'delayed';
    const timer = setTimeout(() => {
      this._timers.delete(timer);
      this._timerOf.delete(job.id);
      this._ready(job);
      this._retryWaits.get(timer)?.end();
      this._retryWaits.delete(timer);
    }, delayMs);
    this._timers.add(timer);
    this._timerOf.set(job.id, timer);
    if (isRetry) {
      let end = (): void => undefined;
      const done = new Promise<void>((resolve) => {
        end = resolve;
      });
      this._retryWaits.set(timer, { done, end });
    }
  }

  /** Puts the job after the waiting jobs of its priority and above. */
  private _ready(job: MemoryJob): void {
    job.state = 'waiting';
    const list = this._waiting.get(job.queue) ?? [];
    const index = list.findIndex((j) => j.wire.priority < job.wire.priority);
    list.splice(index === -1 ? list.length : index, 0, job);
    this._waiting.set(job.queue, list);
    this._pump(job.queue);
  }

  /** Hands waiting jobs to workers with room for them. */
  private _pump(queue: string): void {
    const waiting = this._waiting.get(queue) ?? [];
    for (const worker of this._workers.get(queue) ?? []) {
      while (!worker.isStopped && worker.running.size < worker.options.concurrency) {
        const job = waiting.shift();
        if (job === undefined) {
          return;
        }
        const run = this._run(worker, job).finally(() => {
          worker.running.delete(run);
          this._pump(queue);
        });
        worker.running.add(run);
      }
    }
  }

  private async _run(worker: MemoryWorker, job: MemoryJob): Promise<void> {
    job.state = 'active';
    job.attempts++;
    const outcome = await worker.options.onJob({
      id: job.id,
      value: job.wire.value,
      headers: job.wire.headers,
      attempt: job.attempts,
      retries: job.wire.retries,
      setProgress: (percent) => {
        job.progress = percent;
        return Promise.resolve();
      },
    });
    if (outcome.isOk) {
      job.state = 'completed';
      this._release(job);
    } else if (!outcome.isFinal && job.attempts <= job.wire.retries && this._isConnected) {
      const factor = job.wire.isBackoff ? 2 ** (job.attempts - 1) : 1;
      job.state = 'delayed';
      this._later(job, job.wire.retryDelayMs * factor, true);
    } else {
      job.state = 'failed';
      this._release(job);
    }
    if (!outcome.isOk && outcome.overrun !== undefined) {
      // A timed-out try that still runs keeps its slot.
      await outcome.overrun;
    }
  }

  /** Frees the key of a finished job. */
  private _release(job: MemoryJob): void {
    if (job.wire.key !== undefined) {
      this._keys.delete(`${job.queue} ${job.wire.key}`);
    }
  }
}
