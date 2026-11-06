import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { queues } from '@leyyo/queue';
import { PgBossQueue } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';

afterEach(() => {
  queues.$testReset();
  sqls.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting', () => {
    const boss = PgBossQueue.create('early').attach();
    expect(boss.isConnected).toBe(false);
    expect(boss.hasProgress).toBe(false);
    expect(() => boss.native).toThrow(DeveloperError);
    expect(stereotypes.of(boss)?.sub).toBe('pgboss');
  });

  it('[3.1.2] connecting without a database of the name is a developer error', async () => {
    const error = await PgBossQueue.create('none')
      .database('missing')
      .attach()
      .connect()
      .catch((e: unknown) => e);
    expect((error as DeveloperError).code).toBe('leyyo.sql.not-found');
  });
});
