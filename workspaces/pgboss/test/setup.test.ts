import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  ConfigLoadError,
  envSource,
  registry,
  Sealed,
  stereotypes,
  transportPolicy,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  QueueAuthenticationError,
  queues,
  QueueQuotaError,
  QueueTimeoutError,
  QueueUnavailableError,
  type WireReceived,
} from '@leyyo/queue';
import { QUEUE_PGBOSS_CONFIG, QueuePgboss, QueuePgbossConfig } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { pg } from '@leyyo/sql-postgres/sdk';

// Nothing listens here, so a connection the queue opens itself fails.
const NOWHERE = { host: '127.0.0.1', port: 1, database: 'jobs', user: 'u', connectTimeoutMs: 500 };

afterEach(() => {
  queues.$testReset();
  sqls.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

describe('setup without a server', () => {
  test('[queue-t155] nothing works before connecting', () => {
    const boss = QueuePgboss.create('early').configure(NOWHERE).attach();
    assert.equal(boss.isConnected, false);
    assert.equal(boss.hasProgress, false);
    assert.throws(() => boss.native, testMatch.error({ code: 'leyyo.queue.not-open' }));
    assert.equal(stereotypes.of(boss)?.sub, 'pgboss');
  });

  test('[queue-t156] connecting without the keys of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const boss = QueuePgboss.create('none').configure(QUEUE_PGBOSS_CONFIG).attach();
    await assert.rejects(boss.connect(), ConfigLoadError);
  });

  test('[queue-t157] the config falls back to SQL_POSTGRES_*, except the secret password', () => {
    vi.stubEnv('SQL_POSTGRES_HOST', 'db');
    vi.stubEnv('SQL_POSTGRES_DATABASE', 'app');
    vi.stubEnv('SQL_POSTGRES_USER', 'app');
    vi.stubEnv('SQL_POSTGRES_PASSWORD', 'not-read');
    vi.stubEnv('QUEUE_PGBOSS_DATABASE', 'jobs');
    vi.stubEnv('QUEUE_PGBOSS_SCHEMA', 'jobs');
    for (const key of [
      'PGHOST',
      'PGDATABASE',
      'PGUSER',
      'QUEUE_PGBOSS_HOST',
      'QUEUE_PGBOSS_USER',
      'QUEUE_PGBOSS_PASSWORD',
    ]) {
      vi.stubEnv(key, undefined);
    }
    const boss = QueuePgboss.create().configure(QUEUE_PGBOSS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    const options = boss.$leyyo.options();
    testMatch.like(options, { host: 'db', database: 'jobs', user: 'app', schema: 'jobs' });
    assert.equal(options.password, undefined);
  });

  test('[queue-t192] .policies() goes with the config; given twice or after attach it is a developer error', () => {
    vi.stubEnv('QUEUE_PGBOSS_HOST', 'db');
    vi.stubEnv('QUEUE_PGBOSS_DATABASE', 'jobs');
    vi.stubEnv('QUEUE_PGBOSS_USER', 'jobs');
    vi.stubEnv('QUEUE_PGBOSS_PASSWORD', 'secret');
    const setup = QueuePgboss.create()
      .configure(QUEUE_PGBOSS_CONFIG)
      .policies({ 'orders.send': 'exclusive' });
    assert.equal(
      testTool.codeOf(() => setup.policies({ 'orders.send': 'singleton' })),
      'leyyo.core.setup.repeated-option',
    );
    const boss = setup.attach();
    config.load({ sources: [envSource()] });
    // The connection comes from the config, the password included; the policies from the setup.
    testMatch.like(boss.$leyyo.options(), { host: 'db', database: 'jobs', password: 'secret' });
    assert.equal(
      testTool.codeOf(() => setup.policies({ 'orders.send': 'exclusive' })),
      'leyyo.core.setup.repeated-option',
    );
    const late = QueuePgboss.create('late').configure(NOWHERE);
    late.attach();
    assert.equal(
      testTool.codeOf(() => late.policies({ 'orders.send': 'exclusive' })),
      'leyyo.core.setup.attached',
    );
  });

  test('[queue-t158] refused credentials or grants and timed-out statements do not mark the connection down', () => {
    const boss = QueuePgboss.create('errors').configure(NOWHERE).attach();
    const map = (code: string): unknown =>
      (boss as unknown as { mapError: (e: unknown, op: string) => unknown }).mapError(
        Object.assign(new Error(code), { code }),
        'add',
      );
    assert.ok(map('28P01') instanceof QueueAuthenticationError);
    assert.ok(map('42501') instanceof QueueAuthenticationError);
    assert.ok(map('57014') instanceof QueueTimeoutError);
    assert.ok(map('08006') instanceof QueueUnavailableError);
  });

  test('[queue-t159] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
    const sealed = registry.get(Sealed);
    const fields: (keyof QueuePgbossConfig)[] = [
      'schema',
      'isBaggageTrusted',
      'pollingIntervalSeconds',
      'isListening',
      'retries',
      'retryDelayMs',
      'isBackoff',
      'jobTimeoutMs',
      'heartbeatSeconds',
    ];
    testMatch.same(
      fields.filter((f) => registry.has(QueuePgbossConfig, sealed, f)),
      ['schema', 'isBaggageTrusted'],
    );
  });

  test('[queue-t160] a limit of the server (too many connections, out of memory) is QueueQuotaError (429) and does not mark the connection down', () => {
    const boss = QueuePgboss.create('limits').configure(NOWHERE).attach();
    const map = (code: string): unknown =>
      (boss as unknown as { mapError: (e: unknown, op: string) => unknown }).mapError(
        Object.assign(new Error(code), { code }),
        'add',
      );
    const busy = map('53300');
    assert.ok(busy instanceof QueueQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map('53200') instanceof QueueQuotaError);
    assert.ok(map('55P03') instanceof QueueTimeoutError);
  });
});

describe('sharing (dsr.5.5)', () => {
  test('[queue-t161] an attached PostgreSQL connection with the same parameters is shared, also one that opens at start or names the process scope', async () => {
    const root = SqlPostgres.create('jobs').configure(NOWHERE).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const boss = QueuePgboss.create()
      .configure({ ...NOWHERE, schema: 'jobs' })
      .attach();
    // Shared: the queue opens the root (its host may start later) and no pool of its own; pg-boss
    // then fails on the root, which the stub left closed.
    await assert.rejects(boss.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
    assert.equal(opened.mock.calls.length, 1);

    // `eager` says when the root opens, not to what: no connection parameter.
    queues.$testReset();
    sqls.$testReset();
    const eager = SqlPostgres.create('jobs')
      .configure({ ...NOWHERE, eager: true })
      .attach();
    const eagerOpened = vi.spyOn(eager, 'connect').mockResolvedValue();
    const second = QueuePgboss.create().configure(NOWHERE).attach();
    await assert.rejects(second.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
    assert.equal(eagerOpened.mock.calls.length, 1);

    // `connectionScope: 'process'` is the default: named on one side only, still shared (sql-22).
    queues.$testReset();
    sqls.$testReset();
    const scoped = SqlPostgres.create('jobs')
      .configure({ ...NOWHERE, connectionScope: 'process' })
      .attach();
    const scopedOpened = vi.spyOn(scoped, 'connect').mockResolvedValue();
    const third = QueuePgboss.create().configure(NOWHERE).attach();
    await assert.rejects(third.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
    assert.equal(scopedOpened.mock.calls.length, 1);
  });

  test('[queue-t162] several matching connections stop the start', async () => {
    SqlPostgres.create('one').configure(NOWHERE).attach();
    SqlPostgres.create('two').configure(NOWHERE).attach();
    const boss = QueuePgboss.create().configure(NOWHERE).attach();
    await assert.rejects(boss.connect(), testMatch.error({ code: 'leyyo.queue.ambiguous-share' }));
  });
});

describe('expiry', () => {
  test('[queue-t163] a running job expires a minute after its timeout and its grace, and beats every 30 seconds unless 0 turns it off', () => {
    const limitsOf = (options: object): object => {
      const boss = QueuePgboss.create(`expiry${String(Math.random()).slice(2, 8)}`)
        .configure({ ...NOWHERE, ...options })
        .attach();
      return (boss as unknown as { _limits(): object })._limits();
    };
    // 15 minutes, 45 s of grace (5 %), and the minute.
    testMatch.same(limitsOf({}), { expireInSeconds: 900 + 45 + 60, heartbeatSeconds: 30 });
    testMatch.same(limitsOf({ jobTimeoutMs: 120_000, jobGraceMs: 30_000, heartbeatSeconds: 0 }), {
      expireInSeconds: 120 + 30 + 60,
    });
    assert.throws(
      () => limitsOf({ heartbeatSeconds: 5 }),
      testMatch.error({ code: 'leyyo.queue.invalid-options' }),
    );
  });
});

describe('timed-out jobs', () => {
  test('[queue-t164] a timed-out job that still runs stays active with its slot, and is failed only when it ended', async () => {
    const queue = QueuePgboss.create('overrun').configure(NOWHERE).attach();
    let handle: (jobs: object[]) => Promise<void> = () => Promise.resolve();
    const calls: string[] = [];
    const inner = queue as unknown as {
      _boss: unknown;
      _created: { set(queue: string, value: true): void };
      work(options: object): Promise<{ stop(): Promise<void> }>;
    };
    inner._boss = {
      work: (_queue: string, _options: object, callback: (jobs: object[]) => Promise<void>) => {
        handle = callback;
        return Promise.resolve('w1');
      },
      fail: () => {
        calls.push('fail');
        return Promise.resolve();
      },
      cancel: () => {
        calls.push('cancel');
        return Promise.resolve();
      },
    };
    inner._created.set('emails.send-slow', true);
    let end: () => void = () => undefined;
    const overrun = new Promise<void>((resolve) => {
      end = resolve;
    });
    try {
      await inner.work({
        queue: 'emails.send-slow',
        concurrency: 1,
        onJob: () =>
          Promise.resolve({ isOk: false, error: new Error('timeout'), isFinal: false, overrun }),
      });
      let isDone = false;
      const run = handle([
        { id: 'j1', data: { v: '{}', h: {} }, retryCount: 0, retryLimit: 3 },
      ]).then(() => {
        isDone = true;
      });
      await testTool.settle(20);
      // The handler still runs: the job is not failed (so not tried again), the slot is taken.
      testMatch.same(calls, []);
      assert.equal(isDone, false);
      end();
      await run;
      testMatch.same(calls, ['fail']);
      assert.equal(isDone, true);
    } finally {
      inner._boss = undefined;
    }
  });
});

describe('the claim of a job', () => {
  test('[queue-t381] a stop past its time is told from a claim that is gone', async () => {
    const queue = QueuePgboss.create('claims').configure(NOWHERE).attach();
    let handle: (jobs: object[]) => Promise<void> = () => Promise.resolve();
    const inner = queue as unknown as {
      _boss: unknown;
      _created: { set(queue: string, value: true): void };
      work(options: object): Promise<unknown>;
    };
    inner._boss = {
      work: (_queue: string, _options: object, callback: (jobs: object[]) => Promise<void>) => {
        handle = callback;
        return Promise.resolve('w1');
      },
    };
    inner._created.set('emails.send-claimed', true);
    const taken: WireReceived[] = [];
    try {
      await inner.work({
        queue: 'emails.send-claimed',
        concurrency: 1,
        onJob: (job: WireReceived) => {
          taken.push(job);
          return Promise.resolve({ isOk: true });
        },
      });
      const job = { id: 'j1', data: { v: '{}', h: {} }, retryCount: 0, retryLimit: 3 };
      // As pg-boss aborts them: `failWip` of its stop without a reason, its heartbeat with an error.
      const stopped = new AbortController();
      const gone = new AbortController();
      await handle([{ ...job, signal: stopped.signal }]);
      await handle([{ ...job, signal: gone.signal }]);
      stopped.abort();
      gone.abort(new Error('job j1 is no longer active'));
      testMatch.same(
        taken.map((t) => [t.leaseLost?.aborted, t.isLeaseStopped?.()]),
        [
          [true, true],
          [true, false],
        ],
      );
    } finally {
      inner._boss = undefined;
    }
  });
});

describe('a start that fails', () => {
  test('[queue-t165] a pg-boss that cannot start closes the database it opened; a shared one stays open', async () => {
    const opened = vi.spyOn(SqlPostgres.prototype, 'connect').mockResolvedValue();
    const closed = vi.spyOn(SqlPostgres.prototype, 'close').mockResolvedValue();
    try {
      // Its own database: pg-boss fails on it (the stub left it closed) and it is closed again.
      const own = QueuePgboss.create('own').configure(NOWHERE).attach();
      await assert.rejects(own.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
      assert.equal(opened.mock.calls.length, 1);
      assert.equal(closed.mock.calls.length, 1);
      // A shared database belongs to its own host: never closed here.
      SqlPostgres.create('jobs')
        .configure({ ...NOWHERE, port: 2 })
        .attach();
      const shared = QueuePgboss.create('shared')
        .configure({ ...NOWHERE, port: 2 })
        .attach();
      await assert.rejects(shared.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
      assert.equal(opened.mock.calls.length, 2);
      assert.equal(closed.mock.calls.length, 1);
    } finally {
      opened.mockRestore();
      closed.mockRestore();
    }
  });
});

describe('a queue deleted on the server', () => {
  test('[queue-t166] a send to a queue deleted after it was created creates it again and is sent once more', async () => {
    const queue = QueuePgboss.create('deleted').configure(NOWHERE).attach();
    const queues = new Map<string, object>();
    const calls: string[] = [];
    const inner = queue as unknown as {
      _boss: unknown;
      enqueue(queue: string, jobs: readonly object[]): Promise<string[]>;
    };
    inner._boss = {
      getQueue: (name: string) => Promise.resolve(queues.get(name) ?? null),
      createQueue: (name: string, options: object) => {
        calls.push(`create ${name}`);
        queues.set(name, { name, policy: 'standard', ...options });
        return Promise.resolve();
      },
      send: (name: string) => {
        if (!queues.has(name)) {
          calls.push(`missing ${name}`);
          // As pg-boss throws it for a queue its insert finds deleted.
          return Promise.reject(
            Object.assign(new Error(`Queue ${name} does not exist`), {
              code: 'PGBOSS_QUEUE_NOT_FOUND',
            }),
          );
        }
        calls.push(`send ${name}`);
        return Promise.resolve(`id${String(calls.length)}`);
      },
    };
    const job = { headers: {}, value: '{}', retries: 0, retryDelayMs: 0, isBackoff: false };
    const wire = { ...job, priority: 0, delayMs: 0 };
    try {
      await inner.enqueue('emails.send-welcome', [wire]);
      // Deleted on the server; the connection still remembers it as created.
      queues.delete('emails.send-welcome');
      const ids = await inner.enqueue('emails.send-welcome', [wire]);
      testMatch.same(calls, [
        'create emails.send-welcome',
        'send emails.send-welcome',
        'missing emails.send-welcome',
        'create emails.send-welcome',
        'send emails.send-welcome',
      ]);
      testMatch.same(ids, ['id5']);
    } finally {
      inner._boss = undefined;
    }
  });
});

describe('the transport policy', () => {
  test('[queue-t265] the insecure exception of the options reaches the PostgreSQL connection the queue opens', async () => {
    config.load({ sources: [testTool.source({ DEPLOY_ENV: 'production' })] });
    vi.spyOn(pg, 'Pool').mockImplementation(function () {
      throw new Error('no server in this test');
    });
    const boss = QueuePgboss.create('legacy')
      .configure({
        host: 'db.internal',
        database: 'jobs',
        user: 'u',
        ssl: false,
        insecure: { reason: 'legacy server on a closed network' },
      })
      .attach();
    // pg fails to open here, after the policy let the connection through
    const code = await testTool.rejectionCodeOf(boss.connect());
    assert.ok(code?.startsWith('not-developer-error'), String(code));
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'postgres',
        name: 'legacy',
        tls: 'none',
        reason: 'legacy server on a closed network',
      },
    ]);
  });
});
