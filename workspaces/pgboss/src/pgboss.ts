import { BaseError, DeveloperError, logger } from '@leyyo/core';
import {
  QueueBase,
  QueueSetup,
  type JobInfo,
  type JobState,
  type QueueSettings,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import { sqls } from '@leyyo/sql';
import { SqlPostgres, type SqlPostgresOptions } from '@leyyo/sql-postgres';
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
import {
  QueuePgbossConfig,
  type QueuePgbossConf,
  type QueuePgbossOptions,
} from './config/pgboss.config.ts';

/**
 * The library's own options of `.native(...)`: the pg-boss options Leyyo does not own (how long
 * jobs are kept, maintenance, ...). The database and the schema come from the options.
 */
export type QueuePgbossNative = Omit<ConstructorOptions, keyof DatabaseOptions>;

/**
 * The setup of `QueuePgboss`: `.configure(...)`, `.native(...)` with the options of pg-boss,
 * `.attach()`.
 */
export class QueuePgbossSetup extends QueueSetup<
  QueuePgboss,
  QueuePgbossOptions,
  QueuePgbossConf,
  QueuePgbossNative
> {}

/** The payload on the wire: pg-boss keeps an object and has no headers. */
interface Envelope {
  readonly h: Record<string, string>;
  readonly v: string;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const log = logger.named('leyyo.queue.pgboss');

/** The polling option of a worker, when one is given. */
const pollingOf = (seconds: number | undefined): { pollingIntervalSeconds?: number } =>
  seconds === undefined ? {} : { pollingIntervalSeconds: seconds };

/**
 * A job queue on pg-boss, in PostgreSQL, over a connection of `@leyyo/sql-postgres`:
 * `QueuePgboss.create().configure(QUEUE_PGBOSS_CONFIG).attach()` reads `QUEUE_PGBOSS_*`,
 * `.configure({ host, database, user, password })` takes the options; for services that have
 * PostgreSQL and no Redis. At bootstrap it shares an attached `SqlPostgres` with the same
 * connection parameters (and no `.native(...)`), or opens one of its own with the code of
 * `@leyyo/sql-postgres`. pg-boss runs its statements through that pool and keeps its tables in its own
 * schema; workers look for jobs every `pollingIntervalSeconds`. Retry waits are whole seconds
 * (rounded up), and pg-boss keeps no progress.
 */
export class QueuePgboss extends QueueBase<PgBoss, QueuePgbossOptions, QueuePgbossConf> {
  private readonly _library: QueuePgbossNative;
  private _database: SqlPostgres | undefined;
  private _isOwned = false;
  private _boss: PgBoss | undefined;
  private readonly _created = new Set<string>();

  /** The setup of a pg-boss queue connection. */
  static create(name?: string): QueuePgbossSetup {
    return new QueuePgbossSetup(
      name,
      (settings, n, library) => new QueuePgboss(n, settings, library),
      QueuePgbossConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueuePgbossOptions, QueuePgbossConf>,
    library: QueuePgbossNative | undefined,
  ) {
    super('pgboss', name, settings, library);
    this._library = library ?? {};
  }

  /** pg-boss keeps no progress. */
  override readonly hasProgress: boolean = false;

  /**
   * The pg-boss instance.
   * @throws {DeveloperError} `leyyo.queue.not-open` before `connect`.
   */
  get native(): PgBoss {
    return this._ready();
  }

  /** Whether the database is open and pg-boss runs. */
  get isConnected(): boolean {
    return this._boss !== undefined && this._database?.isConnected === true;
  }

  /**
   * Shares an attached PostgreSQL connection with the same parameters, or opens one of its own,
   * then starts pg-boss, which creates or updates its tables.
   * @throws {ConfigLoadError} when the config of the connection is missing or wrong;
   * {DeveloperError} `leyyo.queue.ambiguous-share` when several attached connections match.
   */
  protected async open(): Promise<void> {
    if (this._boss !== undefined) {
      return;
    }
    const { schema } = this.resolved();
    const own = SqlPostgres.create(this.name).configure(this._serverOf()).$leyyo.build();
    const attached = sqls.list().filter((d): d is SqlPostgres => d instanceof SqlPostgres);
    const shared = this.shareOf(own, attached);
    const database = shared ?? own;
    if (shared !== undefined) {
      this.markShared('sql', shared.name);
    }
    // A shared connection may not be open yet when this host starts first; opening it again is
    // nothing, and its own host closes it.
    await database.connect();
    this._isOwned = shared === undefined;
    const db: Db = {
      executeSql: async (text, values) => {
        const result = await database.native.query(text, values);
        return { rows: result.rows };
      },
    };
    const boss = new PgBoss({ ...this._library, ...(schema === undefined ? {} : { schema }), db });
    boss.on('error', (e) => {
      log.warn('pg-boss failed', e, { queue: this.name });
    });
    await boss.start();
    this._database = database;
    this._boss = boss;
  }

  protected async disconnect(): Promise<void> {
    const boss = this._boss;
    const database = this._database;
    const isOwned = this._isOwned;
    this._boss = undefined;
    this._database = undefined;
    this._isOwned = false;
    this._created.clear();
    // pg-boss stops without closing the pool; a shared connection belongs to its own host.
    await boss?.stop({ graceful: true, close: false });
    if (isOwned) {
      await database?.close();
    }
  }

  protected async sendPing(): Promise<void> {
    this._ready();
    await this._database?.native.query('SELECT 1');
  }

  protected async enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const boss = this._ready();
    await this._ensure(queue);
    const ids: string[] = [];
    if (jobs.some((j) => j.key !== undefined) && this._policyOf(queue) !== 'exclusive') {
      throw new DeveloperError(
        'leyyo.queue.pgboss.key-needs-exclusive',
        'Jobs with a key go to a queue whose policy is exclusive (.configure({ policies }))',
        {
          queue: this.name,
          name: queue,
          hint: 'pg-boss keeps unique keys (its singletonKey) only on a queue whose policy is exclusive.',
          fix: `Give the queue the policy in the options: .configure({ ..., policies: { '${queue}': 'exclusive' } }), or add its jobs without key.`,
        },
      );
    }
    for (const job of jobs) {
      const envelope: Envelope = { h: { ...job.headers }, v: job.value };
      const id = await boss.send(queue, envelope, this._options(job));
      ids.push(id ?? (job.key === undefined ? '' : await this._holder(queue, job.key)));
    }
    return ids;
  }

  /** The ready jobs of the queue row, which pg-boss's monitor keeps; no count of the jobs. */
  protected override async countWaiting(queue: string): Promise<number> {
    const found = await this._ready().getQueue(queue);
    return found?.readyCount ?? 0;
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
        ...pollingOf(this._pollingSeconds()),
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
        {
          queue: this.name,
          name: queue,
          policy,
          existing: found.policy,
          hint: 'pg-boss keeps the policy a queue was created with and cannot change it.',
          fix: `Set policies['${queue}'] back to '${found.policy ?? 'standard'}', use a new queue name for the new policy, or delete the empty queue first (native.deleteQueue('${queue}')).`,
        },
      );
    }
    this._created.add(queue);
  }

  private _policyOf(queue: string): QueuePolicy {
    return this.resolved().policies?.[queue] ?? 'standard';
  }

  /** The id of the unfinished job that holds a key; pg-boss answers no id for a job it drops. */
  private async _holder(queue: string, key: string): Promise<string> {
    const jobs = await this._ready().findJobs<Envelope>(queue, { key });
    const holder = jobs
      .filter((j) => j.state === 'created' || j.state === 'retry' || j.state === 'active')
      .at(-1);
    return holder?.id ?? '';
  }

  /** The connection parameters of the options: those of `@leyyo/sql-postgres` (`dsr.5.5`). */
  private _serverOf(): SqlPostgresOptions {
    const o = this.resolved();
    return {
      host: o.host,
      port: o.port,
      database: o.database,
      user: o.user,
      password: o.password,
      pool: o.pool,
      connectTimeoutMs: o.connectTimeoutMs,
      statementTimeoutMs: o.statementTimeoutMs,
      ssl: o.ssl,
    };
  }

  /** Seconds between two looks for new jobs, when the options give them. */
  private _pollingSeconds(): number | undefined {
    return this.resolved().pollingIntervalSeconds;
  }

  private _ready(): PgBoss {
    if (this._boss === undefined) {
      throw new DeveloperError(
        'leyyo.queue.not-open',
        'The pg-boss queue works once it is connected',
        {
          queue: this.name,
          hint: 'The pg-boss client exists only while the connection is open: QueueHost opens it at bootstrap and closes it at shutdown.',
          fix: 'Use the connection (and .native) after the application has started, not in a constructor or at import; a script awaits connect() first.',
        },
      );
    }
    return this._boss;
  }
}
