import {
  backgroundWork,
  closing,
  DeveloperError,
  logger,
  setupChecks,
  type ConfigClass,
  type StopWork,
} from '@leyyo/core';
import {
  QueueAuthenticationError,
  QueueBase,
  QUEUE_DEFAULT_NAME,
  QueueSetup,
  QueueQuotaError,
  QueueTimeoutError,
  QueueUnavailableError,
  type EventLedger,
  type FailedJob,
  type JobInfo,
  type JobState,
  type QueueCache,
  type QueueErrorClass,
  type QueueFactory,
  type QueueSetupLeyyo,
  type QueueSettings,
  type WireFlowJob,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import { SqlAuthenticationError, sqls } from '@leyyo/sql';
import { SqlPostgres, type SqlPostgresOptions } from '@leyyo/sql-postgres';
import type {
  ConstructorOptions,
  DatabaseOptions,
  Db,
  JobWithMetadata,
  PgBoss,
  QueuePolicy,
  SendOptions,
  WorkOptions,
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
 * The policies of `.policies(...)` of each connection's setup, given once it is built; they win
 * over those of the options.
 */
const setupPolicies = new WeakMap<QueuePgboss, Readonly<Record<string, QueuePolicy>>>();

/** The beat of a running job when none is given: a killed pod's job is taken again within it. */
const DEFAULT_HEARTBEAT_SECONDS = 30;

/**
 * The setup of `QueuePgboss`: `.configure(...)`, `.native(...)` with the options of pg-boss,
 * `.policies(...)`, `.attach()`.
 */
export class QueuePgbossSetup extends QueueSetup<
  QueuePgboss,
  QueuePgbossOptions,
  QueuePgbossConf,
  QueuePgbossNative
> {
  private _policies: Readonly<Record<string, QueuePolicy>> | undefined;
  private _isBuilt = false;
  private readonly _setupName: string;

  constructor(
    name: string | undefined,
    create: QueueFactory<QueuePgboss, QueuePgbossOptions, QueuePgbossConf, QueuePgbossNative>,
    own: ConfigClass<QueuePgbossConf> | undefined,
  ) {
    super(name, create, own);
    this._setupName = name ?? QUEUE_DEFAULT_NAME;
  }

  /**
   * The pg-boss policy of each queue, by its Leyyo name (`standard` when left out), next to a
   * config: `.configure(QUEUE_PGBOSS_CONFIG).policies({ 'orders.send': 'exclusive' })`. Jobs with a
   * unique `key` go only to an `exclusive` queue. Policies given here win over those of the options.
   * @throws {DeveloperError} `leyyo.core.setup.repeated-option` when called twice,
   * `leyyo.core.setup.attached` after the connection was built.
   */
  policies(policies: Readonly<Record<string, QueuePolicy>>): this {
    const setup = { area: 'queue', name: this._setupName, className: 'QueuePgboss' };
    setupChecks.once(this._policies, 'policies', setup);
    setupChecks.open(this._isBuilt, setup, 'policies');
    this._policies = { ...policies };
    return this;
  }

  /**
   *
   */
  override attach(): QueuePgboss {
    return this._withPolicies(super.attach());
  }

  /**
   *
   */
  override get $leyyo(): QueueSetupLeyyo<QueuePgboss> {
    const base = super.$leyyo;
    return { ...base, build: () => this._withPolicies(base.build()) };
  }

  /** Gives a built connection the policies of the setup. */
  private _withPolicies(queue: QueuePgboss): QueuePgboss {
    this._isBuilt = true;
    if (this._policies !== undefined) {
      setupPolicies.set(queue, this._policies);
    }
    return queue;
  }
}

/** The payload on the wire: pg-boss keeps an object and has no headers. */
interface Envelope {
  readonly h: Record<string, string>;
  readonly v: string;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const log = logger.named('leyyo.queue.QueuePgboss');

/**
 * SQLSTATEs of refused credentials or grants: invalid authorization (28000), a wrong password
 * (28P01), insufficient privilege (42501).
 */
const AUTH_STATES = new Set(['28000', '28P01', '42501']);
/**
 * SQLSTATEs of a limit of the server: too many connections (53300), configuration limit exceeded
 * (53400), out of memory (53200).
 */
const QUOTA_STATES = new Set(['53300', '53400', '53200']);
/** SQLSTATEs of a statement that ran out of time: canceled (57014), a lock not available (55P03). */
const TIMEOUT_STATES = new Set(['57014', '55P03']);

/** The channel workers are woken on; the payload is `<schema>:<queue>`. */
const CHANNEL = 'leyyo_queue';

/** A failed job as the table of pg-boss keeps it. */
interface FailedRow {
  readonly id: string;
  readonly retry_count: number;
  readonly completed_on: Date | null;
  readonly output: unknown;
}

/** The client of the pool that listens for added jobs: what of pg's `PoolClient` it uses. */
interface Listener {
  query(text: string): Promise<unknown>;
  on(event: 'notification' | 'error' | 'end', listener: (value: never) => void): unknown;
  release(destroy?: boolean): void;
}

/** The polling option of a worker, when one is given. */
const pollingOf = (seconds: number | undefined): { pollingIntervalSeconds?: number } =>
  seconds === undefined ? {} : { pollingIntervalSeconds: seconds };

/** How long after `jobTimeoutMs` and `jobGraceMs` pg-boss takes a running job as lost. */
const EXPIRY_MARGIN_SECONDS = 60;

/** The code pg-boss gives the error of a queue that does not exist. */
const QUEUE_NOT_FOUND = 'PGBOSS_QUEUE_NOT_FOUND';
/** PostgreSQL's undefined table: the own table of a queue (`partition`) that was deleted. */
const UNDEFINED_TABLE = '42P01';
/** pg-boss's message for a missing queue, when it leaves the error without its code. */
const QUEUE_MISSING = /^Queue .+ does not exist$/;

/** How often the events past their time are deleted, at most: once a minute per connection. */
const EVENT_PRUNE_INTERVAL_MS = 60_000;
/** The most events past their time one prune deletes. */
const EVENT_PRUNE_BATCH = 1000;

/** Runs a statement on the pool of the connection. */
type EventQuery = (text: string, values?: unknown[]) => Promise<{ rowCount: number | null }>;

/**
 * The events of a pg-boss connection in PostgreSQL (outbox-65): the table `leyyo_event` in the
 * schema of pg-boss, made on its first use, a row per event of a queue with the job that holds it
 * (`holder`, `NULL` once it finished) and the end of its time (`expires_at`). A claim is one upsert
 * that takes a free, expired or own row; rows past their time are deleted at most once a minute,
 * a batch at a time, after a finish.
 */
class PgbossEventLedger implements EventLedger {
  private _isReady = false;
  private _prunedAt = 0;

  constructor(
    private readonly _query: () => EventQuery,
    private readonly _schema: () => string,
  ) {}

  async claim(queue: string, eventId: string, jobId: string, holdMs: number): Promise<boolean> {
    await this._ensure();
    const result = await this._query()(
      `INSERT INTO ${this._table()} AS e (queue, event_id, holder, expires_at)
       VALUES ($1, $2, $3, now() + $4::float8 * interval '1 millisecond')
       ON CONFLICT (queue, event_id) DO UPDATE
         SET holder = EXCLUDED.holder, expires_at = EXCLUDED.expires_at
         WHERE e.expires_at <= now() OR e.holder = EXCLUDED.holder
       RETURNING 1`,
      [queue, eventId, jobId, holdMs],
    );
    return result.rowCount === 1;
  }

  async finish(queue: string, eventId: string, windowMs: number): Promise<void> {
    await this._ensure();
    await this._query()(
      `INSERT INTO ${this._table()} AS e (queue, event_id, holder, expires_at)
       VALUES ($1, $2, NULL, now() + $3::float8 * interval '1 millisecond')
       ON CONFLICT (queue, event_id) DO UPDATE SET holder = NULL, expires_at = EXCLUDED.expires_at`,
      [queue, eventId, windowMs],
    );
    await this._prune();
  }

  /** Forgets that the table exists: the next open may point at another database or schema. */
  forget(): void {
    this._isReady = false;
    this._prunedAt = 0;
  }

  /** Makes the table once; another process may make it at the same time. */
  private async _ensure(): Promise<void> {
    if (this._isReady) {
      return;
    }
    const table = this._table();
    try {
      await this._query()(
        `CREATE TABLE IF NOT EXISTS ${table} (
           queue text NOT NULL,
           event_id text NOT NULL,
           holder text,
           expires_at timestamptz NOT NULL,
           PRIMARY KEY (queue, event_id)
         )`,
      );
      await this._query()(
        `CREATE INDEX IF NOT EXISTS ix_leyyo_event_expires_at ON ${table} (expires_at)`,
      );
    } catch (e) {
      // Two processes making it at once: one of them fails on the catalog's unique index.
      const found = await this._query()('SELECT 1 WHERE to_regclass($1::text) IS NOT NULL', [
        table,
      ]);
      if (found.rowCount !== 1) {
        throw e;
      }
      const again = await this._query()(
        `SELECT 1 FROM pg_indexes WHERE schemaname = $1 AND indexname = 'ix_leyyo_event_expires_at'`,
        [this._schema()],
      );
      if (again.rowCount !== 1) {
        throw e;
      }
    }
    this._isReady = true;
  }

  /** Deletes a batch of events past their time, at most once per `EVENT_PRUNE_INTERVAL_MS`. */
  private async _prune(): Promise<void> {
    const now = Date.now();
    if (now - this._prunedAt < EVENT_PRUNE_INTERVAL_MS) {
      return;
    }
    this._prunedAt = now;
    const table = this._table();
    try {
      await this._query()(
        `DELETE FROM ${table} WHERE ctid = ANY (ARRAY(
           SELECT ctid FROM ${table} WHERE expires_at < now() LIMIT ${String(EVENT_PRUNE_BATCH)}
         ))`,
      );
    } catch (e) {
      // Only a cleanup: the next one deletes them.
      log.debug('the events past their time could not be deleted', {
        error: e instanceof Error ? e.name : typeof e,
      });
    }
  }

  private _table(): string {
    return `"${this._schema().replaceAll('"', '""')}".leyyo_event`;
  }
}

/**
 * A job queue on pg-boss, in PostgreSQL, over a connection of `@leyyo/sql-postgres`:
 * `QueuePgboss.create().configure(QUEUE_PGBOSS_CONFIG).attach()` reads `QUEUE_PGBOSS_*`,
 * `.configure({ host, database, user, password })` takes the options; for services that have
 * PostgreSQL and no Redis. At bootstrap it shares an attached `SqlPostgres` with the same
 * connection parameters (and no `.native(...)`), or opens one of its own with the code of
 * `@leyyo/sql-postgres`. pg-boss runs its statements through that pool and keeps its tables in its own
 * schema; workers look for jobs every `pollingIntervalSeconds`. Retry waits are whole seconds
 * (rounded up), and pg-boss keeps no progress. A running job is taken as lost (and tried again) a
 * minute after `jobTimeoutMs` and `jobGraceMs` (pg-boss's `expireInSeconds`), or sooner when its
 * worker stops beating (`heartbeatSeconds`, 30 by default): delivery is at least once.
 */
export class QueuePgboss extends QueueBase<PgBoss, QueuePgbossOptions, QueuePgbossConf> {
  private readonly _library: QueuePgbossNative;
  private _database: SqlPostgres | undefined;
  private _isOwned = false;
  private _boss: PgBoss | undefined;
  /** The events its workers ran, in a table of its schema (`eventLedger`). */
  private readonly _events = new PgbossEventLedger(
    () => {
      const database = this.assertOpen(this._database, 'pg-boss');
      return (text, values) => database.native.query(text, values);
    },
    () => this._schema(),
  );
  /** The queues known to exist, so they are created once (`maxQueues` of them). */
  private readonly _created: QueueCache<true> = this.queueCache('created queues');
  private readonly _workers = new Map<string, Set<string>>();
  private _listener: Listener | undefined;
  private readonly _openingListeners = new Set<Listener>();
  /** The next try to listen again, while one waits. */
  /** Cancels the planned try to listen again (`backgroundWork.retryLater`). */
  private _relisten: StopWork | undefined;
  /** Tries to listen that failed in a row: the wait before the next one grows with them. */
  private _listenFailures = 0;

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
  /** pg-boss throttles keys in clock slots (`sendThrottled`). */
  override readonly hasKeyWindows: boolean = true;
  /** pg-boss debounces keys by editing the waiting job of the key (`upsert`). */
  override readonly hasDebounce: boolean = true;
  /** pg-boss limits the jobs of a group over every worker (`groupConcurrency`). */
  override readonly hasGroups: boolean = true;
  override readonly hasFailedJobs: boolean = true;
  /** pg-boss runs a job once the jobs it depends on completed (`flow`). */
  override readonly hasFlows: boolean = true;
  /** A job that has not started is deleted in one statement (`cancel`). */
  override readonly hasCancel: boolean = true;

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
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._boss !== undefined) {
      return;
    }
    const { schema } = this.resolved();
    // Loaded on the first open: an application whose connection never opens never loads pg-boss.
    const { PgBoss: Boss } = await import('pg-boss');
    signal?.throwIfAborted();
    const own = SqlPostgres.create(this.name).configure(this._serverOf()).$leyyo.build();
    const attached = sqls.list().filter((d): d is SqlPostgres => d instanceof SqlPostgres);
    const shared = this.shareOf(own, attached);
    const database = shared ?? own;
    if (shared !== undefined) {
      this.markShared('sql', shared.name);
    }
    // A shared connection may not be open yet when this host starts first; opening it again is
    // nothing, and its own host closes it.
    const canceled = Promise.withResolvers<never>();
    canceled.promise.catch(() => undefined);
    const onAbort = (): void => {
      canceled.reject(
        new QueueUnavailableError({ connection: this.name, driver: this.tech, op: 'connect' }),
      );
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    try {
      // The open of a shared connection is its host's: only the wait for it ends.
      await Promise.race([
        database.connect(shared === undefined ? signal : undefined),
        canceled.promise,
      ]);
      signal?.throwIfAborted();
    } catch (e) {
      signal?.removeEventListener('abort', onAbort);
      if (signal?.aborted !== true) {
        throw e;
      }
      if (shared === undefined) {
        void closing.quietly(() => database.close(), { area: 'queue', connection: this.name });
      }
      throw new QueueUnavailableError({
        connection: this.name,
        driver: this.tech,
        op: 'connect',
      });
    }
    let isStarting = true;
    const db: Db = {
      executeSql: async (text, values) => {
        // A query of several statements answers one result per statement (pg's array); pg-boss
        // reads the rows of all of them (its claims check the lock's row that comes first), as
        // its own adapter gives them. Only the last one's rows made it fail with "Cannot read
        // properties of undefined (reading 'some')" and "rowsCacheStats is not iterable".
        const result: unknown =
          isStarting && signal !== undefined
            ? await this._startupSql(database, text, values, signal)
            : await database.native.query(text, values);
        const results = (Array.isArray(result) ? result : [result]) as { rows?: unknown[] }[];
        return { rows: results.flatMap((r) => r.rows ?? []) };
      },
    };
    const boss = new Boss({ ...this._library, ...(schema === undefined ? {} : { schema }), db });
    boss.on('error', (e) => {
      log.warn('pg-boss failed', e, { queue: this.name });
    });
    try {
      await Promise.race([boss.start(), canceled.promise]);
      signal?.throwIfAborted();
    } catch (e) {
      // A shared pool belongs to its own host. On abort do not wait for SDK stop to finish: it
      // waits for the very startup being canceled.
      const fields = { area: 'queue', tech: 'pgboss', connection: this.name };
      const stop = closing.quietly(() => boss.stop({ graceful: false, close: false }), fields);
      if (signal?.aborted) {
        if (shared === undefined) {
          void closing.quietly(() => database.close(), fields);
        }
        throw new QueueUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      await stop;
      if (shared === undefined) {
        await closing.quietly(() => database.close(), fields);
      }
      throw e;
    } finally {
      signal?.removeEventListener('abort', onAbort);
    }
    isStarting = false;
    this._isOwned = shared === undefined;
    this._database = database;
    this._boss = boss;
    if (this.resolved().isListening !== false) {
      // Listening only wakes the workers sooner; they poll without it. A failure never fails the
      // open, which is done: listening is tried again in the background.
      try {
        await this._listen();
      } catch (e) {
        this._listenLost(e);
      }
    }
  }

  /** Uses a private checkout for startup SQL so cancellation need not close a shared pool. */
  private async _startupSql(
    database: SqlPostgres,
    text: string,
    values: unknown[] | undefined,
    signal: AbortSignal,
  ): Promise<unknown> {
    signal.throwIfAborted();
    const client = await database.native.connect();
    const discard = (): void => {
      this._release(client);
    };
    let failed = false;
    signal.addEventListener('abort', discard, { once: true });
    try {
      if (signal.aborted) {
        discard();
        signal.throwIfAborted();
      }
      return await client.query(text, values);
    } catch (e) {
      failed = true;
      throw e;
    } finally {
      signal.removeEventListener('abort', discard);
      if (!signal.aborted) {
        client.release(failed);
      }
    }
  }

  protected async disconnect(signal?: AbortSignal): Promise<void> {
    const boss = this._boss;
    const database = this._database;
    const isOwned = this._isOwned;
    this._boss = undefined;
    this._database = undefined;
    this._isOwned = false;
    this._created.clear();
    this._events.forget();
    this._workers.clear();
    this._relisten?.();
    this._relisten = undefined;
    this._listenFailures = 0;
    const listener = this._listener;
    this._listener = undefined;
    if (listener !== undefined) {
      this._release(listener);
    }
    for (const candidate of this._openingListeners) {
      this._release(candidate);
    }
    this._openingListeners.clear();
    // pg-boss stops without closing the pool; a shared connection belongs to its own host.
    const stopping = Promise.resolve().then(() => boss?.stop({ graceful: true, close: false }));
    const expired = Promise.withResolvers<undefined>();
    const onAbort = (): void => {
      expired.resolve(undefined);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    if (signal?.aborted) {
      onAbort();
    }
    try {
      await Promise.race([stopping, expired.promise]);
    } finally {
      signal?.removeEventListener('abort', onAbort);
      if (isOwned) {
        await database?.close();
      }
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
    if (
      jobs.some(
        (j) => j.key !== undefined && j.throttleMs === undefined && j.debounceMs === undefined,
      ) &&
      this._policyOf(queue) !== 'exclusive'
    ) {
      throw new DeveloperError(
        'leyyo.queue.pgboss.key-needs-exclusive',
        'Jobs with a key go to a queue whose policy is exclusive (.policies({ ... }))',
        {
          connection: this.name,
          driver: this.tech,
          name: queue,
          hint: 'pg-boss keeps unique keys (its singletonKey) only on a queue whose policy is exclusive.',
          fix: `Give the queue the policy on the setup: .configure(QUEUE_PGBOSS_CONFIG).policies({ '${queue}': 'exclusive' }) (or policies in the options), or add its jobs without key.`,
        },
      );
    }
    if (jobs.some((j) => j.debounceMs !== undefined) && this._policyOf(queue) !== 'standard') {
      throw new DeveloperError(
        'leyyo.queue.pgboss.debounce-needs-standard',
        'Debounced jobs go to a queue whose policy is standard',
        {
          connection: this.name,
          driver: this.tech,
          name: queue,
          policy: this._policyOf(queue),
          hint: `A debounce edits the waiting job of its key and adds a new one while the job runs; a ${this._policyOf(queue)} queue holds keys (or jobs) of its own and would drop that add.`,
          fix: `Leave the queue standard (remove '${queue}' from policies), or add its jobs without debounceMs.`,
        },
      );
    }
    for (const job of jobs) {
      const envelope: Envelope = { h: { ...job.headers }, v: job.value };
      const { debounceMs, throttleMs, key } = job;
      if (debounceMs !== undefined && key !== undefined) {
        ids.push(
          await this._again([queue], () =>
            this._debounce(boss, queue, envelope, job, key, debounceMs),
          ),
        );
        continue;
      }
      if (throttleMs !== undefined && key !== undefined) {
        // The key goes as an argument of its own; as `singletonKey` it would hold until finished.
        const options = this._options(job, false);
        const seconds = Math.max(1, Math.ceil(throttleMs / 1000));
        const id = await this._again([queue], () =>
          boss.sendThrottled(queue, envelope, options, seconds, key),
        );
        ids.push(id ?? (await this._holder(queue, key, true)));
        continue;
      }
      const id = await this._again([queue], () => boss.send(queue, envelope, this._options(job)));
      ids.push(id ?? (key === undefined ? '' : await this._holder(queue, key)));
    }
    await this._notify([queue]);
    return ids;
  }

  protected override async enqueueFlow(
    jobs: readonly WireFlowJob[],
  ): Promise<Record<string, string>> {
    const boss = this._ready();
    const queues = [...new Set(jobs.map((j) => j.queue))];
    for (const queue of queues) {
      await this._ensure(queue);
    }
    const ids = await this._again(queues, () =>
      boss.flow(
        jobs.map((j) => ({
          ref: j.ref,
          name: j.queue,
          data: { h: { ...j.headers }, v: j.value } satisfies Envelope,
          options: this._options(j),
          ...(j.dependsOn.length === 0 ? {} : { dependsOn: [...j.dependsOn] }),
        })),
      ),
    );
    await this._notify(queues);
    return ids;
  }

  protected override async findFailedJobs(
    queue: string,
    limit: number,
    offset: number,
  ): Promise<{ readonly items: readonly FailedJob[]; readonly total: number }> {
    this._ready();
    await this._ensure(queue);
    const database = this._database;
    if (database === undefined) {
      return { items: [], total: 0 };
    }
    const table = this._table();
    const rows = await database.native.query<FailedRow>(
      `SELECT id, retry_count, completed_on, output FROM ${table}
        WHERE name = $1 AND state IN ('failed', 'cancelled')
        ORDER BY completed_on DESC NULLS LAST, id DESC LIMIT $2 OFFSET $3`,
      [queue, limit, offset],
    );
    const counted = await database.native.query<{ readonly total: string }>(
      `SELECT count(*) AS total FROM ${table} WHERE name = $1 AND state IN ('failed', 'cancelled')`,
      [queue],
    );
    return {
      items: rows.rows.map((r) => {
        const reason = this._reasonOf(r.output);
        return {
          queue,
          id: r.id,
          attempts: r.retry_count + 1,
          ...(reason === undefined ? {} : { reason }),
          ...(r.completed_on === null ? {} : { failedAt: r.completed_on.toISOString() }),
        };
      }),
      total: Number(counted.rows[0]?.total ?? 0),
    };
  }

  protected override async retryFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    this._ready();
    await this._ensure(queue);
    const known = ids.filter((i) => UUID.test(i));
    if (known.length === 0 || this._database === undefined) {
      return;
    }
    // pg-boss's own retry gives a failed job one more try and leaves a cancelled one; this one
    // gives both the tries they had at first, as on the other drivers.
    await this._database.native.query(
      `UPDATE ${this._table()}
        SET state = 'retry', retry_count = 0, completed_on = NULL, output = NULL,
          start_after = now()
        WHERE name = $1 AND id = ANY($2::uuid[]) AND state IN ('failed', 'cancelled')`,
      [queue, known],
    );
    await this._notify([queue]);
  }

  protected override async removeFailedJobs(queue: string, ids: readonly string[]): Promise<void> {
    const boss = this._ready();
    await this._ensure(queue);
    const known = ids.filter((i) => UUID.test(i));
    if (known.length === 0 || this._database === undefined) {
      return;
    }
    const failed = await this._database.native.query<{ readonly id: string }>(
      `SELECT id FROM ${this._table()}
        WHERE name = $1 AND id = ANY($2::uuid[]) AND state IN ('failed', 'cancelled')`,
      [queue, known],
    );
    if (failed.rows.length > 0) {
      await boss.deleteJob(
        queue,
        failed.rows.map((r) => r.id),
      );
    }
  }

  /**
   * Deletes the job while it has not started (`created`, or `retry` waiting for its next try) in
   * one statement, so a worker that takes it meanwhile keeps it. pg-boss's own `cancel` would
   * cancel a running job too, and leave it among the failed ones. A job of a flow is left: its
   * dependents would wait for it forever.
   */
  protected override async cancelJob(queue: string, id: string): Promise<boolean> {
    this._ready();
    await this._ensure(queue);
    if (!UUID.test(id) || this._database === undefined) {
      return false;
    }
    const schema = `"${this._schema().replaceAll('"', '""')}"`;
    const deleted = await this._database.native.query<{ readonly id: string }>(
      `DELETE FROM ${this._table()} j
        WHERE j.name = $1 AND j.id = $2::uuid AND j.state IN ('created', 'retry')
          AND NOT EXISTS (
            SELECT 1 FROM ${schema}.job_dependency d
             WHERE (d.child_name = $1 AND d.child_id = $2::uuid)
                OR (d.parent_name = $1 AND d.parent_id = $2::uuid))
        RETURNING j.id`,
      [queue, id],
    );
    return deleted.rows.length > 0;
  }

  protected override errorClassOf(e: unknown): QueueErrorClass | undefined {
    // The database of the queue refused its credentials while it opened (`SqlPostgres.connect`).
    if (e instanceof SqlAuthenticationError) {
      return QueueAuthenticationError;
    }
    const code = typeof e === 'object' && e !== null ? (e as { code?: unknown }).code : undefined;
    if (typeof code !== 'string') {
      return undefined;
    }
    return AUTH_STATES.has(code)
      ? QueueAuthenticationError
      : QUOTA_STATES.has(code)
        ? QueueQuotaError
        : TIMEOUT_STATES.has(code)
          ? QueueTimeoutError
          : undefined;
  }

  protected async readJob(queue: string, id: string): Promise<JobInfo | undefined> {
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
        ...(options.groupConcurrency === undefined
          ? {}
          : { groupConcurrency: options.groupConcurrency }),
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
          // pg-boss aborts it when its heartbeat finds the claim gone (expired, failed or taken
          // elsewhere): the base then stops the handler (fencing).
          leaseLost: job.signal,
          // A lost claim has an error of its own; a stop past its time aborts with the default one.
          isLeaseStopped: () => job.signal.reason instanceof DOMException,
        });
        if (outcome.isOk) {
          return;
        }
        if (outcome.overrun !== undefined) {
          // A timed-out try that still runs keeps its job (active, its heartbeat beating) and its
          // slot of localConcurrency: the job is failed once the try ended (or the worker stops),
          // so it never runs twice at once. Only a try that outlives the expiry (a minute after the
          // grace) is taken as lost by pg-boss and may run again meanwhile.
          await outcome.overrun;
        }
        if (outcome.isFinal) {
          // A cancelled job is not tried again; its attempt is the one this worker holds.
          await boss.cancel(options.queue, { id: job.id, retryCount: job.retryCount });
          // pg-boss's cancel keeps no output: the reason is written beside it, fenced to the
          // same attempt, so `listFailed` gives it as for a job that ran out of tries.
          await this._database?.native.query(
            `UPDATE ${this._table()} SET output = $4::jsonb
              WHERE name = $1 AND id = $2::uuid AND retry_count = $3 AND state = 'cancelled'`,
            [
              options.queue,
              job.id,
              job.retryCount,
              JSON.stringify({ name: this.failedReasonOf(outcome.error) }),
            ],
          );
        } else {
          // pg-boss keeps what a handler throws (its message and stack) as the output of the job;
          // it is failed here with the FQN of the error's class only (`failedReasonOf`), never the
          // handler's message, which may
          // hold the job's data. Fenced to this attempt like the cancel, and tried again while
          // tries are left.
          await boss.fail(
            options.queue,
            { id: job.id, retryCount: job.retryCount },
            { name: this.failedReasonOf(outcome.error) },
          );
        }
      },
    );
    const ids = this._workers.get(options.queue) ?? new Set<string>();
    ids.add(id);
    this._workers.set(options.queue, ids);
    return {
      // Counted live (pg-boss's own counts are refreshed by its maintenance only): the jobs due
      // that no worker took yet, on the index pg-boss fetches with.
      waiting: async () => {
        const counted = await this._database?.native.query<{ readonly total: string }>(
          `SELECT count(*) AS total FROM ${this._table()}
            WHERE name = $1 AND state < 'active' AND NOT blocked AND start_after <= now()`,
          [options.queue],
        );
        return Number(counted?.rows[0]?.total ?? 0);
      },
      stop: async () => {
        ids.delete(id);
        if (this._boss === boss) {
          await boss.offWork(options.queue, { id, wait: true });
        }
      },
    };
  }

  /**
   * Listens for added jobs on a client of its own, and wakes the workers of their queues. A client
   * that fails to listen goes back to the pool; one that breaks or ends later is replaced
   * (`_listenLost`).
   */
  private async _listen(): Promise<void> {
    const database = this._database;
    if (database === undefined || this._listener !== undefined) {
      return;
    }
    const boss = this._boss;
    const schema = this._schema();
    const listener: Listener = await database.native.connect();
    if (!this._canInstallListener(database, boss)) {
      this._release(listener);
      return;
    }
    this._openingListeners.add(listener);
    const lost = (e: unknown): void => {
      if (this._listener === listener) {
        this._listener = undefined;
        this._release(listener);
        this._listenLost(e);
      }
    };
    listener.on(
      'notification',
      (message: { readonly channel: string; readonly payload?: string }) => {
        const [from, queue] = (message.payload ?? '').split(/:(.*)/s);
        if (
          this._listener === listener &&
          message.channel === CHANNEL &&
          from === schema &&
          queue !== undefined
        ) {
          for (const worker of this._workers.get(queue) ?? []) {
            this._boss?.notifyWorker(worker);
          }
        }
      },
    );
    listener.on('error', (e: Error) => {
      lost(e);
    });
    listener.on('end', () => {
      lost(undefined);
    });
    try {
      await listener.query(`LISTEN ${CHANNEL}`);
    } catch (e) {
      if (this._openingListeners.delete(listener)) {
        this._release(listener);
        throw e;
      }
      return;
    }
    if (!this._openingListeners.delete(listener)) {
      return;
    }
    if (!this._canInstallListener(database, boss)) {
      // Closed while it started to listen.
      this._release(listener);
      return;
    }
    this._listener = listener;
    this._listenFailures = 0;
  }

  private _canInstallListener(database: SqlPostgres, boss: PgBoss | undefined): boolean {
    return this._database === database && this._boss === boss && this._listener === undefined;
  }

  /**
   * The listener broke, ended or could not start: listen again after a growing wait
   * (`retryDelayOf`: 1 s doubled up to 30 s, spread by ±20 %).
   */
  private _listenLost(e: unknown): void {
    log.warn('the pg-boss listener was lost; workers poll until it is back', e, {
      queue: this.name,
    });
    if (this._database === undefined || this._relisten !== undefined) {
      return;
    }
    this._listenFailures++;
    const delayMs = this.retryDelayOf(this._listenFailures);
    // A planned try of `backgroundWork` (never keeps the process alive), not deferred: the stop
    // must not wait for a listener it is about to close.
    this._relisten = backgroundWork.retryLater(
      'leyyo.queue.pgboss.QueuePgboss.relisten',
      delayMs,
      () => {
        this._relisten = undefined;
        return this._listen().catch((again: unknown) => {
          this._listenLost(again);
        });
      },
    );
  }

  /** Gives a client back to the pool, destroyed; one given back already is left alone. */
  private _release(listener: Listener): void {
    try {
      listener.release(true);
    } catch {
      // Released once already, e.g. after it broke.
    }
  }

  /** Tells the listeners of every process that jobs were added to the queues. */
  private async _notify(queues: readonly string[]): Promise<void> {
    if (this.resolved().isListening === false || this._database === undefined) {
      return;
    }
    const schema = this._schema();
    for (const queue of queues) {
      await this._database.native.query('SELECT pg_notify($1, $2)', [
        CHANNEL,
        `${schema}:${queue}`,
      ]);
    }
  }

  /** The events its workers ran are kept in a table of its schema (`PgbossEventLedger`). */
  protected override eventLedger(): EventLedger {
    return this._events;
  }

  /** The schema of pg-boss. */
  private _schema(): string {
    return this.resolved().schema ?? 'pgboss';
  }

  /** The job table of pg-boss, quoted. */
  private _table(): string {
    return `"${this._schema().replaceAll('"', '""')}".job`;
  }

  /** The FQN (or name) of the error class a failed job keeps in its output (`failedReasonOf`). */
  private _reasonOf(output: unknown): string | undefined {
    if (typeof output === 'object' && output !== null && 'name' in output) {
      const name = (output as { readonly name: unknown }).name;
      return typeof name === 'string' ? name : undefined;
    }
    return undefined;
  }

  /** The pg-boss options of a job: tries, waits and priority. */
  private _options(job: WireJob, isKeyed = true): SendOptions {
    return {
      retryLimit: job.retries,
      retryDelay: Math.ceil(job.retryDelayMs / 1000),
      retryBackoff: job.isBackoff,
      priority: job.priority,
      ...(job.key === undefined || !isKeyed ? {} : { singletonKey: job.key }),
      ...(job.group === undefined ? {} : { group: { id: job.group } }),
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

  /**
   * Runs a send; when it fails because a queue it writes to is gone (deleted on the server after
   * it was created here), forgets the queues, creates them again and runs the send once more.
   */
  private async _again<T>(queues: readonly string[], send: () => Promise<T>): Promise<T> {
    try {
      return await send();
    } catch (e) {
      if (!this._isMissing(e)) {
        throw e;
      }
      for (const queue of queues) {
        this._created.delete(queue);
      }
      for (const queue of queues) {
        await this._ensure(queue);
      }
      return await send();
    }
  }

  /** Whether an error of pg-boss says that a queue (or its own table) does not exist. */
  private _isMissing(e: unknown): boolean {
    if (typeof e !== 'object' || e === null) {
      return false;
    }
    const { code, message } = e as { readonly code?: unknown; readonly message?: unknown };
    return (
      code === QUEUE_NOT_FOUND ||
      code === UNDEFINED_TABLE ||
      (typeof message === 'string' && QUEUE_MISSING.test(message))
    );
  }

  /** Creates the queue once; another process may create it at the same time. */
  private async _ensure(queue: string): Promise<void> {
    if (this._created.has(queue)) {
      return;
    }
    const boss = this._ready();
    const policy = this._policyOf(queue);
    const limits = this._limits();
    let found = await boss.getQueue(queue);
    if (found === null) {
      try {
        await boss.createQueue(queue, { policy, ...limits });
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
          connection: this.name,
          driver: this.tech,
          name: queue,
          policy,
          existing: found.policy,
          hint: 'pg-boss keeps the policy a queue was created with and cannot change it.',
          fix: `Set policies['${queue}'] back to '${found.policy ?? 'standard'}', use a new queue name for the new policy, or delete the empty queue first (native.deleteQueue('${queue}')).`,
        },
      );
    }
    if (
      found !== null &&
      (found.expireInSeconds !== limits.expireInSeconds ||
        (found.heartbeatSeconds ?? null) !== (limits.heartbeatSeconds ?? null))
    ) {
      // A queue made with other limits takes the current ones; its jobs inherit them.
      await boss.updateQueue(queue, {
        expireInSeconds: limits.expireInSeconds,
        heartbeatSeconds: limits.heartbeatSeconds ?? null,
      });
    }
    this._created.set(queue, true);
  }

  /**
   * The expiry and the heartbeat of the queues: a job is taken as lost a minute after its
   * `jobTimeoutMs` and `jobGraceMs`, so the base fails a try that runs too long (after its grace)
   * before pg-boss gives it to another worker.
   * The heartbeat is 30 seconds by default (a killed pod's job is taken again within about half a
   * minute, not after its expiry), off at 0.
   * @throws {DeveloperError} `leyyo.queue.invalid-options` for a heartbeat under 10 seconds but 0.
   */
  private _limits(): { expireInSeconds: number; heartbeatSeconds?: number } {
    const heartbeatSeconds = this.resolved().heartbeatSeconds ?? DEFAULT_HEARTBEAT_SECONDS;
    if (
      heartbeatSeconds !== 0 &&
      (!Number.isSafeInteger(heartbeatSeconds) || heartbeatSeconds < 10)
    ) {
      throw new DeveloperError(
        'leyyo.queue.invalid-options',
        'heartbeatSeconds is 0 or an integer of at least 10',
        {
          option: 'heartbeatSeconds',
          value: heartbeatSeconds,
          hint: 'pg-boss takes a heartbeat of at least 10 seconds; a worker beats at half of it.',
          fix: 'Give heartbeatSeconds a whole number of 10 or more, e.g. .configure({ ..., heartbeatSeconds: 60 }), 0 to turn it off, or leave it out for 30.',
        },
      );
    }
    return {
      expireInSeconds:
        Math.ceil((this.jobTimeoutMs() + this.jobGraceMs()) / 1000) + EXPIRY_MARGIN_SECONDS,
      ...(heartbeatSeconds === 0 ? {} : { heartbeatSeconds }),
    };
  }

  private _policyOf(queue: string): QueuePolicy {
    return setupPolicies.get(this)?.[queue] ?? this.resolved().policies?.[queue] ?? 'standard';
  }

  /**
   * Adds a debounced job: edits the newest job of the key that has not started yet (its data and
   * its start, `debounceMs` from now), or adds one when none waits, also while one runs.
   */
  private async _debounce(
    boss: PgBoss,
    queue: string,
    envelope: Envelope,
    job: WireJob,
    key: string,
    debounceMs: number,
  ): Promise<string> {
    const result = await boss.upsert(queue, envelope, {
      singletonKey: key,
      match: 'newest',
      startAfter: new Date(Date.now() + debounceMs),
      priority: job.priority,
      retryLimit: job.retries,
      retryDelay: Math.ceil(job.retryDelayMs / 1000),
      retryBackoff: job.isBackoff,
      ...(job.group === undefined ? {} : { group: { id: job.group } }),
    });
    return result.jobs[0] ?? (await this._holder(queue, key));
  }

  /** The id of the unfinished job that holds a key; pg-boss answers no id for a job it drops. */
  private async _holder(queue: string, key: string, isThrottle = false): Promise<string> {
    const jobs = await this._ready().findJobs<Envelope>(queue, { key });
    // A throttle holds the key also after its job finished: the latest job holds it.
    const holder = isThrottle
      ? jobs.toSorted((a, b) => a.createdOn.getTime() - b.createdOn.getTime()).at(-1)
      : jobs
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
      // the exception from the transport policy goes with the server it is for; an unset one
      // (`QUEUE_PGBOSS_INSECURE_REASON` missing) is none, and leaves the parameters as they are
      ...(o.insecure?.reason === undefined ? {} : { insecure: { reason: o.insecure.reason } }),
    };
  }

  /** Seconds between two looks for new jobs, when the options give them. */
  private _pollingSeconds(): number | undefined {
    return this.resolved().pollingIntervalSeconds;
  }

  private _ready(): PgBoss {
    return this.assertOpen(this._boss, 'pg-boss');
  }
}
