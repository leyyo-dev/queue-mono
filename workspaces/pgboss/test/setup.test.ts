import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  QueueAuthenticationError,
  queues,
  QueueTimeoutError,
  QueueUnavailableError,
} from '@leyyo/queue';
import { QUEUE_PGBOSS_CONFIG, QueuePgboss, QueuePgbossConfig } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';

// Nothing listens here, so a connection the queue opens itself fails.
const NOWHERE = { host: '127.0.0.1', port: 1, database: 'jobs', user: 'u', connectTimeoutMs: 500 };

afterEach(() => {
  queues.$testReset();
  sqls.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting', () => {
    const boss = QueuePgboss.create('early').configure(NOWHERE).attach();
    expect(boss.isConnected).toBe(false);
    expect(boss.hasProgress).toBe(false);
    expect(() => boss.native).toThrow(
      expect.objectContaining({ code: 'leyyo.queue.not-open' }) as DeveloperError,
    );
    expect(stereotypes.of(boss)?.sub).toBe('pgboss');
  });

  it('[3.1.2] connecting without the keys of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const boss = QueuePgboss.create('none').configure(QUEUE_PGBOSS_CONFIG).attach();
    await expect(boss.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] the config falls back to SQL_POSTGRES_*, except the secret password', () => {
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
    expect(options).toMatchObject({ host: 'db', database: 'jobs', user: 'app', schema: 'jobs' });
    expect(options.password).toBeUndefined();
  });

  it('[3.1.4] refused credentials or grants and timed-out statements do not mark the connection down', () => {
    const boss = QueuePgboss.create('errors').configure(NOWHERE).attach();
    const map = (code: string): unknown =>
      (boss as unknown as { mapError: (e: unknown, op: string) => unknown }).mapError(
        Object.assign(new Error(code), { code }),
        'add',
      );
    expect(map('28P01')).toBeInstanceOf(QueueAuthenticationError);
    expect(map('42501')).toBeInstanceOf(QueueAuthenticationError);
    expect(map('57014')).toBeInstanceOf(QueueTimeoutError);
    expect(map('08006')).toBeInstanceOf(QueueUnavailableError);
  });

  it('[3.1.5] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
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
    expect(fields.filter((f) => registry.has(QueuePgbossConfig, sealed, f))).toEqual([
      'schema',
      'isBaggageTrusted',
    ]);
  });
});

describe('[3.2] sharing (dsr.5.5)', () => {
  it('[3.2.1] an attached PostgreSQL connection with the same parameters is shared', async () => {
    const root = SqlPostgres.create('jobs').configure(NOWHERE).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const boss = QueuePgboss.create()
      .configure({ ...NOWHERE, schema: 'jobs' })
      .attach();
    // Shared: the queue opens the root (its host may start later) and no pool of its own; pg-boss
    // then fails on the root, which the stub left closed.
    await expect(boss.connect()).rejects.toMatchObject({ code: 'leyyo.sql.not-open' });
    expect(opened).toHaveBeenCalledOnce();
  });

  it('[3.2.2] several matching connections stop the start', async () => {
    SqlPostgres.create('one').configure(NOWHERE).attach();
    SqlPostgres.create('two').configure(NOWHERE).attach();
    const boss = QueuePgboss.create().configure(NOWHERE).attach();
    await expect(boss.connect()).rejects.toMatchObject({ code: 'leyyo.queue.ambiguous-share' });
  });
});

describe('[3.3] expiry', () => {
  it('[3.3.1] a running job expires a minute after its timeout and its grace', () => {
    const limitsOf = (options: object): object => {
      const boss = QueuePgboss.create(`expiry${String(Math.random()).slice(2, 8)}`)
        .configure({ ...NOWHERE, ...options })
        .attach();
      return (boss as unknown as { _limits(): object })._limits();
    };
    // 15 minutes, 90 s of grace (10 %), and the minute.
    expect(limitsOf({})).toEqual({ expireInSeconds: 900 + 90 + 60 });
    expect(limitsOf({ jobTimeoutMs: 120_000, jobGraceMs: 30_000 })).toEqual({
      expireInSeconds: 120 + 30 + 60,
    });
  });
});
