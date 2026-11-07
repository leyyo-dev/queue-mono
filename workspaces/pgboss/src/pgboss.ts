import { BaseError, DeveloperError, logger } from '@leyyo/core';
import {
  Queue,
  QueueSetup,
  type JobInfo,
  type JobState,
  type QueueSetupOptions,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import { sqls } from '@leyyo/sql';
import { PostgresDatabase } from '@leyyo/sql-postgres';
import {
  PgBoss,
  type ConstructorOptions,
  type DatabaseOptions,
  type Db,
  type JobWithMetadata,
  type QueuePolicy,
  type SendOptions,
  type WorkOptions,
} from 'pg-boss';

/**
 * The options of `.pgboss(...)`: the pg-boss options Leyyo does not own, the `schema` of its
 * tables (`pgboss` by default) and how often a worker looks for jobs.
 */
export type PgBossOptions = Omit<ConstructorOptions, keyof DatabaseOptions> & {
  readonly schema?: string;
  /** Seconds between two looks for new jobs, at least 0.5; 2 by default. */
  readonly pollingIntervalSeconds?: number;
  /**
   * The pg-boss policy of a queue, by its Leyyo name; `standard` when left out. Jobs with a unique
   * `key` go only to an `exclusive` queue, where every job should carry a key: pg-boss lets one
   * unkeyed job wait or run there at a time.
   */
  readonly policies?: Readonly<Record<string, QueuePolicy>>;
};

/** Options a pg-boss queue setup collects, by setup method. */
export interface PgBossSetupOptions extends QueueSetupOptions {
  readonly database?: string | PostgresDatabase;
  readonly pgboss?: PgBossOptions;
}

/** The setup of `PgBossQueue`: `.database(...)`, `.pgboss(...)`, `.queue(...)`, `.attach()`. */
export class PgBossSetup extends QueueSetup<PgBossQueue, PgBossSetupOptions> {
  /** The database of `@leyyo/sql-postgres` it keeps its jobs in, by its name or itself; `default` when left out. */
  database(database: string | PostgresDatabase): this {
    return this.set('database', database);
  }

  /** The options of pg-boss, passed through. */
  pgboss(options: PgBossOptions): this {
    return this.set('pgboss', options);
  }
}

/** The payload on the wire: pg-boss keeps an object and has no headers. */
interface Envelope {
  readonly h: Record<string, string>;
  readonly v: string;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const log = logger.named('leyyo.queue.pgboss');

/**
 * A job queue on pg-boss, in PostgreSQL, over a database of `@leyyo/sql-postgres`:
 * `PgBossQueue.create().database('main').attach()`, for services that have PostgreSQL and no
 * Redis. pg-boss runs its statements through the database's pool and keeps its tables in its own
 * schema; workers look for jobs every `pollingIntervalSeconds`. Retry waits are whole seconds
 * (rounded up), and pg-boss keeps no progress.
 */
export class PgBossQueue extends Queue<PgBoss> {
  private readonly _database: string | PostgresDatabase | undefined;
  private readonly _bossOptions: Omit<PgBossOptions, 'pollingIntervalSeconds' | 'policies'>;
  private readonly _pollingSeconds: number | undefined;
  private readonly _policies: Readonly<Record<string, QueuePolicy>>;
  private _resolved: PostgresDatabase | undefined;
  private _boss: PgBoss | undefined;
  private readonly _created = new Set<string>();

  /** The setup of a pg-boss queue connection. */
  static create(name?: string): PgBossSetup {
    return new PgBossSetup(name, (o, n) => new PgBossQueue(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<PgBossSetupOptions>) {
    super('pgboss', name, options.queue);
    this._database = options.database;
    const { pollingIntervalSeconds, policies = {}, ...bossOptions } = options.pgboss ?? {};
    this._bossOptions = bossOptions;
    this._pollingSeconds = pollingIntervalSeconds;
    this._policies = policies;
  }

  /** pg-boss keeps no progress. */
  override readonly hasProgress: boolean = false;

  /**
   * The pg-boss instance.
   * @throws {DeveloperError} `leyyo.queue.pgboss.not-connected` before `connect`.
   */
  get native(): PgBoss {
    return this._ready();
  }

  /** Whether the database is open and pg-boss runs. */
  get isConnected(): boolean {
    return this._boss !== undefined && this._resolved?.isConnected === true;
  }

  /**
   * Opens the database when it is not open, then starts pg-boss, which creates or updates its
   * tables.
   * @throws {DeveloperError} `leyyo.sql.not-found` and the other checks of `sqls.get`.
   */
  async connect(): Promise<void> {
    if (this._boss !== undefined) {
      return;
    }
    const database =
      this._database instanceof PostgresDatabase
        ? this._database
        : sqls.get(PostgresDatabase, this._database);
    await database.connect();
    const db: Db = {
      executeSql: async (text, values) => {
        const result = await database.native.query(text, values);
        return { rows: result.rows };
      },
    };
    const boss = new PgBoss({ ...this._bossOptions, db });
    boss.on('error', (e) => {
      log.warn('pg-boss failed', e, { queue: this.name });
    });
    await boss.start();
    this._resolved = database;
    this._boss = boss;
  }

  protected async disconnect(): Promise<void> {
    const boss = this._boss;
    this._boss = undefined;
    this._created.clear();
    // The database belongs to its own host; pg-boss stops without closing its pool.
    await boss?.stop({ graceful: true, close: false });
  }

  protected async sendPing(): Promise<void> {
    this._ready();
    await this._resolved?.native.query('SELECT 1');
  }

  protected async enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const boss = this._ready();
    await this._ensure(queue);
    const ids: string[] = [];
    if (jobs.some((j) => j.key !== undefined) && this._policyOf(queue) !== 'exclusive') {
      throw new DeveloperError(
        'leyyo.queue.pgboss.key-needs-exclusive',
        'Jobs with a key go to a queue whose policy is exclusive (.pgboss({ policies }))',
        { queue: this.name, name: queue },
      );
    }
    for (const job of jobs) {
      const envelope: Envelope = { h: { ...job.headers }, v: job.value };
      const id = await boss.send(queue, envelope, this._options(job));
      ids.push(id ?? (job.key === undefined ? '' : await this._holder(queue, job.key)));
    }
    return ids;
  }

  protected async findJob(queue: string, id: string): Promise<JobInfo | undefined> {
    // pg-boss ids are UUIDs; anything else is a job it never had.
    if (!UUID.test(id)) {
      return undefined;
    }
    const boss = this._ready();
    await this._ensure(queue);
    const [job] = await boss.findJobs<Envelope>(queue, { id });
    return job === undefined ? undefined : { queue, id, ...this._stateOf(job) };
  }

  protected async work(options: WireProcessOptions): Promise<WireProcessor> {
    const boss = this._ready();
    await this._ensure(options.queue);
    const id = await boss.work<Envelope, unknown, WorkOptions & { includeMetadata: true }>(
      options.queue,
      {
        batchSize: 1,
        includeMetadata: true,
        localConcurrency: options.concurrency,
        ...(this._pollingSeconds === undefined
          ? {}
          : { pollingIntervalSeconds: this._pollingSeconds }),
      },
      async ([job]) => {
        if (job === undefined) {
          return;
        }
        const outcome = await options.onJob({
          id: job.id,
          value: job.data.v,
          headers: job.data.h,
          attempt: job.retryCount + 1,
          retries: job.retryLimit,
        });
        if (outcome.isOk) {
          return;
        }
        if (outcome.isFinal) {
          // A cancelled job is not tried again; its attempt is the one this worker holds.
          await boss.cancel(options.queue, { id: job.id, retryCount: job.retryCount });
          return;
        }
        throw outcome.error instanceof Error ? outcome.error : BaseError.from(outcome.error);
      },
    );
    return {
      stop: async () => {
        if (this._boss === boss) {
          await boss.offWork(options.queue, { id, wait: true });
        }
      },
    };
  }

  /** The pg-boss options of a job: tries, waits and priority. */
  private _options(job: WireJob): SendOptions {
    return {
      retryLimit: job.retries,
      retryDelay: Math.ceil(job.retryDelayMs / 1000),
      retryBackoff: job.isBackoff,
      priority: job.priority,
      ...(job.key === undefined ? {} : { singletonKey: job.key }),
      ...(job.delayMs === 0 ? {} : { startAfter: new Date(Date.now() + job.delayMs) }),
    };
  }

  /** The Leyyo state and the tries made of a pg-boss job; a cancelled job is a failed one. */
  private _stateOf(job: JobWithMetadata<Envelope>): Pick<JobInfo, 'state' | 'attempts'> {
    const isLater = job.startAfter.getTime() > Date.now();
    const states: Record<JobWithMetadata['state'], JobState> = {
      created: isLater ? 'delayed' : 'waiting',
      retry: isLater ? 'delayed' : 'waiting',
      active: 'active',
      completed: 'completed',
      cancelled: 'failed',
      failed: 'failed',
    };
    return {
      state: states[job.state],
      attempts: job.state === 'created' ? 0 : job.retryCount + 1,
    };
  }

  /** Creates the queue once; another process may create it at the same time. */
  private async _ensure(queue: string): Promise<void> {
    if (this._created.has(queue)) {
      return;
    }
    const boss = this._ready();
    const policy = this._policyOf(queue);
    let found = await boss.getQueue(queue);
    if (found === null) {
      try {
        await boss.createQueue(queue, { policy });
      } catch (e) {
        if ((await boss.getQueue(queue)) === null) {
          throw e;
        }
      }
      found = await boss.getQueue(queue);
    }
    if (found !== null && (found.policy ?? 'standard') !== policy) {
      throw new DeveloperError(
        'leyyo.queue.pgboss.policy-mismatch',
        'The queue exists with another policy; pg-boss cannot change it',
        { queue: this.name, name: queue, policy, existing: found.policy },
      );
    }
    this._created.add(queue);
  }

  private _policyOf(queue: string): QueuePolicy {
    return this._policies[queue] ?? 'standard';
  }

  /** The id of the unfinished job that holds a key; pg-boss answers no id for a job it drops. */
  private async _holder(queue: string, key: string): Promise<string> {
    const jobs = await this._ready().findJobs<Envelope>(queue, { key });
    const holder = jobs
      .filter((j) => j.state === 'created' || j.state === 'retry' || j.state === 'active')
      .at(-1);
    return holder?.id ?? '';
  }

  private _ready(): PgBoss {
    if (this._boss === undefined) {
      throw new DeveloperError(
        'leyyo.queue.pgboss.not-connected',
        'The pg-boss queue works once it is connected',
        { queue: this.name },
      );
    }
    return this._boss;
  }
}
