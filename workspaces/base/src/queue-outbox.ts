import { randomUUID } from 'node:crypto';
import {
  backgroundWork,
  BaseError,
  DeveloperError,
  logger,
  ServiceUnavailableError,
  settings,
  timeLimits,
} from '@leyyo/core';
import { retryTool } from '@leyyo/util-retry';
import type { WireJob } from './base.ts';
import { QueueOutboxSettings } from './queue-outbox.settings.ts';

/**
 * The transaction a job is added in (`add(queue, input, { tx })`): a transaction of `@leyyo/sql`
 * (the `tx` of `transaction(async (tx) => ...)`), or the connection itself inside a
 * `@Transactional` method, whose statements join the open transaction. It must be a transaction of
 * the SQL connection the outbox names (`.outbox({ sql })` of the setup).
 */
export interface QueueTransaction {
  /** Runs one statement in the transaction. */
  execute(sql: string, params?: readonly unknown[]): Promise<unknown>;
}

/**
 * Where the jobs added in a transaction wait (`.outbox({ ... })` of the setup), and how the relay
 * moves them to the queue; the relay's values win over `QueueOutboxSettings`.
 * Part of the connection's own outbox table, deprecated since 2026-12-07 (queue-300).
 */
export interface QueueOutboxOptions {
  /** The SQL connection of `@leyyo/sql` whose transactions carry the jobs (`sqls.get(sql)`). */
  readonly sql: string;
  /** The outbox table; `leyyo_queue_outbox` when missing. Lowercase snake_case. */
  readonly table?: string;
  /** Jobs per round; `QueueOutboxSettings.batchSize` (100) when missing. */
  readonly batchSize?: number;
  /** The wait after a round that found less than a batch, in milliseconds (1000). */
  readonly intervalMs?: number;
  /** The failures of a job before it is parked (10). */
  readonly maxAttempts?: number;
  /** The first wait before a failed job is tried again, in milliseconds, doubling up to 5 minutes (1000). */
  readonly retryMs?: number;
  /** How long a relay holds a job it adds, in milliseconds (60 000). */
  readonly leaseMs?: number;
}

/**
 * The table of the outbox when the options name none.
 * Part of the connection's own outbox table, deprecated since 2026-12-07 (queue-300).
 */
export const QUEUE_OUTBOX_TABLE = 'leyyo_queue_outbox';

/** The day the connection's own outbox table may go, in the next major of `@leyyo/queue`. */
export const QUEUE_OUTBOX_SUNSET = '2027-06-07';

/** What the outbox needs of a SQL connection of `@leyyo/sql`. */
interface OutboxSql {
  readonly tech: string;
  execute(sql: string, params?: readonly unknown[]): Promise<OutboxResult>;
}

/** The result of a statement, as `@leyyo/sql` gives it. */
interface OutboxResult {
  readonly rows: Record<string, unknown>[];
  readonly affected: number;
}

/** A row of the outbox as a round reads it. */
interface OutboxRow {
  readonly id: string;
  readonly queue: string;
  readonly job: WireJob;
  readonly attempts: number;
}

/** How a database writes what differs between them. */
interface OutboxDialect {
  /** The placeholder of the parameter at `index` (from 1). */
  param(index: number): string;
  /** The statements that create the table and its index when they are missing. */
  create(table: string): readonly string[];
  /**
   * Whether those statements may run in a caller's transaction (PostgreSQL, SQLite); MySQL commits
   * the transaction on a DDL statement.
   */
  readonly isDdlTransactional: boolean;
}

const COLUMNS = (job: string): string =>
  [
    'id VARCHAR(36) NOT NULL PRIMARY KEY',
    'connection VARCHAR(255) NOT NULL',
    'queue VARCHAR(255) NOT NULL',
    `job ${job} NOT NULL`,
    'created_at BIGINT NOT NULL',
    'attempts INTEGER NOT NULL DEFAULT 0',
    'retry_at BIGINT',
    'parked_at BIGINT',
    'failure VARCHAR(255)',
    'claimed_by VARCHAR(36)',
    'claimed_until BIGINT',
  ].join(', ');

/** The table and its index, where both may be created when missing. */
const CREATE = (table: string): readonly string[] => [
  `CREATE TABLE IF NOT EXISTS ${table} (${COLUMNS('TEXT')})`,
  `CREATE INDEX IF NOT EXISTS ix_${table}_connection_created_at ON ${table} (connection, created_at)`,
];

/** The databases the outbox runs on, by the `tech` of their `@leyyo/sql` driver. */
const DIALECTS: Readonly<Record<string, OutboxDialect>> = {
  postgres: { param: (index) => `$${String(index)}`, create: CREATE, isDdlTransactional: true },
  sqlite: { param: () => '?', create: CREATE, isDdlTransactional: true },
  mysql: {
    param: () => '?',
    // MySQL has no `CREATE INDEX IF NOT EXISTS`: the index is part of the table.
    create: (table) => [
      `CREATE TABLE IF NOT EXISTS ${table} (${COLUMNS('LONGTEXT')}, INDEX ix_${table}_connection_created_at (connection, created_at))`,
    ],
    isDdlTransactional: false,
  },
};

const TABLE = /^[a-z_][a-z0-9_]{0,47}$/;

/** The longest wait before a failed job is tried again. */
const RETRY_MAX_MS = 300_000;

const log = logger.named('leyyo.queue.QueueOutbox');

/**
 * The outbox of a queue connection (`.outbox({ sql })` of its setup): `add(queue, input, { tx })`
 * writes the job into a table of the caller's SQL database, in the caller's transaction, so the job
 * is committed or rolled back with the record that asks for it; the relay adds the committed jobs
 * to the queue and deletes them. Its approach is the outbox of `@leyyo/entity` (`OutboxRelay`):
 *
 * - Every pod may run a relay; a relay claims a job before it adds it (`claimed_by`,
 *   `claimed_until`, held for `leaseMs`), so two relays never add one job at the same time.
 * - An unavailable queue (`ServiceUnavailableError`, 503) stops the round: the jobs wait and are
 *   tried again, never counted as failed. Any other failure is the job's own: it counts an attempt
 *   and waits (`retryMs`, doubling up to 5 minutes); after `maxAttempts` it is parked
 *   (`parked_at`), logged as an error and never added (an operator sets `parked_at` to `NULL` to
 *   add it again).
 * - Delivery is at least once: a relay that dies between the add and the delete, or an add that
 *   outlasts its claim, adds the job again, so handlers are idempotent.
 * - Jobs are added in the order they were written, but a failed job lets the later ones pass.
 *
 * `QueueHost` starts the relay of every connection with an outbox at bootstrap (not in a task of
 * `leyyo run`) and stops it at shutdown; `runOnce` and `tick` run it by hand. The relay creates the
 * table and its index on its first round (PostgreSQL, MySQL, SQLite), outside any transaction; on
 * PostgreSQL and SQLite a job written before that round creates them in the caller's transaction.
 * Part of the connection's own outbox table, deprecated since 2026-12-07 (queue-300).
 */
export class QueueOutbox {
  /** The queue connection this outbox belongs to; its rows carry it in `connection`. */
  readonly connection: string;
  /** The SQL connection of the outbox. */
  readonly sql: string;
  /** The table of the outbox. */
  readonly table: string;
  private readonly _options: QueueOutboxOptions;
  private readonly _enqueue: (queue: string, jobs: readonly WireJob[]) => Promise<string[]>;
  private readonly _id = randomUUID();
  private _isCreated = false;
  private _running: Promise<void> | undefined;
  private _roundAbort: AbortController | undefined;
  private _isStopping = false;
  private _wake: (() => void) | undefined;

  /**
   * Made by the queue connection from the options of its setup; never by the application.
   * @throws {DeveloperError} `leyyo.queue.outbox-invalid` for an empty `sql` or a table name that
   * is not lowercase snake_case.
   * @internal
   */
  constructor(
    connection: string,
    options: QueueOutboxOptions,
    enqueue: (queue: string, jobs: readonly WireJob[]) => Promise<string[]>,
  ) {
    const table = options.table ?? QUEUE_OUTBOX_TABLE;
    if (options.sql.length === 0 || !TABLE.test(table)) {
      throw new DeveloperError(
        'leyyo.queue.outbox-invalid',
        'An outbox names a SQL connection and a table in lowercase snake_case',
        {
          queue: connection,
          sql: options.sql,
          table,
          hint: 'The table name goes into the statements of the outbox as it is, so only lowercase letters, digits and _ are taken (at most 48).',
          fix: `Give the name of an attached SQL connection and a plain table: .outbox({ sql: 'main' }) or .outbox({ sql: 'main', table: '${QUEUE_OUTBOX_TABLE}' }).`,
        },
      );
    }
    this.connection = connection;
    this.sql = options.sql;
    this.table = table;
    this._options = options;
    this._enqueue = enqueue;
  }

  /**
   * Writes jobs into the outbox in the caller's transaction and answers their outbox ids, which the
   * relay does not keep as the jobs' ids in the queue.
   * @throws {DeveloperError} `leyyo.queue.outbox-unsupported-sql` for a database the outbox does
   * not run on; the errors of the transaction's statement as they are.
   * @internal
   */
  async write(tx: QueueTransaction, queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const dialect = this._dialectOf((await this._database()).tech);
    const now = Date.now();
    if (!this._isCreated && dialect.isDdlTransactional) {
      // A job written before the relay's first round (it creates the table outside any
      // transaction) creates it in the caller's transaction, which keeps or drops it with the job.
      for (const statement of dialect.create(this.table)) {
        await tx.execute(statement);
      }
    }
    const ids = jobs.map(() => randomUUID());
    const params: unknown[] = [];
    const rows = jobs.map((job, index) => {
      const start = params.length;
      params.push(ids[index], this.connection, queue, JSON.stringify(job), now);
      return `(${[1, 2, 3, 4, 5].map((i) => dialect.param(start + i)).join(', ')})`;
    });
    await tx.execute(
      `INSERT INTO ${this.table} (id, connection, queue, job, created_at) VALUES ${rows.join(', ')}`,
      params,
    );
    return ids;
  }

  /**
   * Adds one batch of the oldest jobs that are due and deletes them; returns how many it added.
   * An unavailable queue stops the batch and is thrown; a job that fails otherwise stays in the
   * outbox, waits and counts an attempt, and the batch goes on. The relay's shutdown signal stops
   * the round at its next dispatch or persistence boundary.
   */
  async runOnce(signal?: AbortSignal): Promise<number> {
    signal?.throwIfAborted();
    const db = await this._database();
    signal?.throwIfAborted();
    const dialect = this._dialectOf(db.tech);
    await this._create(db, dialect);
    signal?.throwIfAborted();
    const p = (index: number): string => dialect.param(index);
    const now = Date.now();
    const found = await db.execute(
      `SELECT id, queue, job, attempts FROM ${this.table} WHERE connection = ${p(1)} AND parked_at IS NULL AND (retry_at IS NULL OR retry_at <= ${p(2)}) AND (claimed_until IS NULL OR claimed_until <= ${p(3)}) ORDER BY created_at, id LIMIT ${String(this._batchSize())}`,
      [this.connection, now, now],
    );
    let count = 0;
    for (const raw of found.rows) {
      signal?.throwIfAborted();
      const row: OutboxRow = {
        id: String(raw['id']),
        queue: String(raw['queue']),
        job: JSON.parse(String(raw['job'])) as WireJob,
        attempts: Number(raw['attempts'] ?? 0),
      };
      const leaseMs = Math.max(1, this._options.leaseMs ?? this._settings().leaseMs);
      const claimed = await db.execute(
        `UPDATE ${this.table} SET claimed_by = ${p(1)}, claimed_until = ${p(2)} WHERE id = ${p(3)} AND (claimed_until IS NULL OR claimed_until <= ${p(4)})`,
        [this._id, Date.now() + leaseMs, row.id, Date.now()],
      );
      if (claimed.affected !== 1) {
        // Another relay holds it, or added it meanwhile.
        continue;
      }
      if (signal?.aborted === true) {
        // Not sent yet: give the claim back, so another relay takes the job at once.
        await this._release(db, dialect, row.id);
        signal.throwIfAborted();
      }
      // From here on the round finishes this job before it looks at the signal again: a job that
      // was sent is deleted, and a failed one is released or counted. Stopping between the send
      // and the delete would leave a sent job claimed, to be sent again when its claim expires.
      try {
        await this._enqueue(row.queue, [row.job]);
      } catch (e) {
        if (e instanceof ServiceUnavailableError) {
          await this._release(db, dialect, row.id);
          throw e;
        }
        await this._failed(db, dialect, row, e);
        continue;
      }
      await db.execute(`DELETE FROM ${this.table} WHERE id = ${p(1)} AND claimed_by = ${p(2)}`, [
        row.id,
        this._id,
      ]);
      count++;
    }
    return count;
  }

  /**
   * Runs batches (`runOnce`) until one adds fewer than the batch size, without a loop of its own;
   * for a platform cron. No batch starts after `deadline`. Adds nothing while the relay runs its
   * own loop (`start`). An unavailable queue stops it and is thrown.
   */
  async tick(deadline?: Date): Promise<number> {
    if (this._running !== undefined) {
      return 0;
    }
    let added = 0;
    while (deadline === undefined || Date.now() < deadline.getTime()) {
      const count = await this.runOnce();
      added += count;
      if (count < this._batchSize()) {
        break;
      }
    }
    return added;
  }

  /** Runs rounds until `stop`; a failed round is logged and tried again after the interval. */
  start(): void {
    if (this._running !== undefined) {
      return;
    }
    this._isStopping = false;
    const controller = new AbortController();
    this._roundAbort = controller;
    this._running = this._loop(controller.signal)
      .catch((e: unknown) => {
        log.error('the outbox relay stopped with an error', BaseError.cast(e), {
          queue: this.connection,
        });
      })
      .finally(() => {
        this._running = undefined;
        this._roundAbort = undefined;
      });
  }

  /**
   * Stops after the running round; a wait between two rounds ends at once. If the round outlasts
   * the given shutdown budget, it stops at its next boundary and any held claim can expire.
   */
  async stop(timeoutMs?: number): Promise<void> {
    this._isStopping = true;
    this._wake?.();
    const running = this._running;
    if (running === undefined) {
      return;
    }
    const controller = this._roundAbort;
    if (timeoutMs !== undefined && (await timeLimits.outlasts(running, timeoutMs))) {
      controller?.abort();
      log.warn('an outbox round did not stop in time', { queue: this.connection, timeoutMs });
      return;
    }
    await running;
  }

  /** Whether the relay runs its own loop (`start`). */
  get isRunning(): boolean {
    return this._running !== undefined;
  }

  private async _loop(signal: AbortSignal): Promise<void> {
    while (!this._hasStopped()) {
      let added = 0;
      try {
        added = await this.runOnce(signal);
      } catch (e) {
        if (signal.aborted) {
          return;
        }
        log.warn('outbox round failed', BaseError.cast(e), { queue: this.connection });
      }
      if (added < this._batchSize() && !this._hasStopped()) {
        const wait = Math.max(0, this._options.intervalMs ?? this._settings().intervalMs);
        // On the timers of `backgroundWork`: unref'd on Node.js, due at the next tick on an isolate.
        await new Promise<void>((resolve) => {
          const stopWait = backgroundWork.retryLater('leyyo.queue.QueueOutbox.wait', wait, () => {
            resolve();
            return Promise.resolve();
          });
          this._wake = () => {
            stopWait();
            resolve();
          };
        });
        this._wake = undefined;
      }
    }
  }

  /** Read through a method, so a `stop` during a round is seen after it. */
  private _hasStopped(): boolean {
    return this._isStopping;
  }

  /** Gives a claim back after an unavailable queue, so any relay adds it next round. */
  private async _release(db: OutboxSql, dialect: OutboxDialect, id: string): Promise<void> {
    try {
      await db.execute(
        `UPDATE ${this.table} SET claimed_by = NULL, claimed_until = NULL WHERE id = ${dialect.param(1)} AND claimed_by = ${dialect.param(2)}`,
        [id, this._id],
      );
    } catch (e) {
      // It ends with its lease; the round stops for the unavailable queue anyway.
      log.warn('a claim of an outbox job could not be given back', BaseError.cast(e), { id });
    }
  }

  /** Counts a failure of a job: it waits before the next try, or is parked after the last one. */
  private async _failed(
    db: OutboxSql,
    dialect: OutboxDialect,
    row: OutboxRow,
    error: unknown,
  ): Promise<void> {
    const attempts = row.attempts + 1;
    const maxAttempts = Math.max(1, this._options.maxAttempts ?? this._settings().maxAttempts);
    const retryMs = Math.max(0, this._options.retryMs ?? this._settings().retryMs);
    const failure = (error instanceof Error ? error.name : typeof error).slice(0, 255);
    const isParked = attempts >= maxAttempts;
    const now = Date.now();
    // The wait of `retryTool` (`@leyyo/util-retry`): `retryMs` doubled per failure, capped;
    // without jitter, since every job waits on its own `retry_at` already.
    const retryAt = isParked
      ? null
      : now +
        retryTool.delayOf(
          {
            times: maxAttempts,
            delayMs: Math.round(retryMs),
            maxDelayMs: RETRY_MAX_MS,
            jitter: 'none',
          },
          attempts,
        );
    const p = (index: number): string => dialect.param(index);
    try {
      await db.execute(
        `UPDATE ${this.table} SET attempts = ${p(1)}, failure = ${p(2)}, retry_at = ${p(3)}, parked_at = ${p(4)}, claimed_by = NULL, claimed_until = NULL WHERE id = ${p(5)} AND claimed_by = ${p(6)}`,
        [attempts, failure, retryAt, isParked ? now : null, row.id, this._id],
      );
    } catch (e) {
      log.warn('a failure of an outbox job could not be written', BaseError.cast(e), {
        id: row.id,
        name: row.queue,
      });
      return;
    }
    const params = { id: row.id, queue: this.connection, name: row.queue, attempts };
    if (isParked) {
      log.error('an outbox job failed too often and is parked', BaseError.cast(error), params);
    } else {
      log.warn('an outbox job failed and waits', BaseError.cast(error), params);
    }
  }

  /** Creates the table and its index once per relay, outside any transaction of a caller. */
  private async _create(db: OutboxSql, dialect: OutboxDialect): Promise<void> {
    if (this._isCreated) {
      return;
    }
    for (const statement of dialect.create(this.table)) {
      await db.execute(statement);
    }
    this._isCreated = true;
  }

  /** The SQL connection of the outbox; `@leyyo/sql` is loaded only by a connection with one. */
  private async _database(): Promise<OutboxSql> {
    const { sqls } = await import('@leyyo/sql');
    return sqls.get(this.sql);
  }

  private _dialectOf(tech: string): OutboxDialect {
    const dialect = DIALECTS[tech];
    if (dialect === undefined) {
      throw new DeveloperError(
        'leyyo.queue.outbox-unsupported-sql',
        `The outbox of a queue does not run on ${tech} yet`,
        {
          queue: this.connection,
          sql: this.sql,
          tech,
          hint: `The outbox writes its own statements; it knows ${Object.keys(DIALECTS).join(', ')}.`,
          fix: 'Name a SQL connection of PostgreSQL, MySQL or SQLite in .outbox({ sql }), or add the job after the transaction committed.',
        },
      );
    }
    return dialect;
  }

  private _batchSize(): number {
    return Math.max(1, this._options.batchSize ?? this._settings().batchSize);
  }

  private _settings(): QueueOutboxSettings {
    return settings.get(QueueOutboxSettings);
  }
}
