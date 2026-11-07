import { afterAll, describe, expect, it } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { queues } from '@leyyo/queue';
import { PgBossQueue } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';
import { PostgresDatabase } from '@leyyo/sql-postgres';

// Runs against a real server when QUEUE_PG_URL is set; skipped otherwise.
const url = process.env['QUEUE_PG_URL'];
const schema = `p${String(process.pid)}x${String(Date.now())}`;

describe.skipIf(url === undefined)('[4.1] policies', () => {
  const { hostname, port, pathname, username, password } = new URL(url ?? 'postgres://x@y/z');
  const database = PostgresDatabase.create(`${schema}-db`)
    .sql({
      host: hostname,
      port: Number(port || '5432'),
      database: pathname.slice(1),
      user: decodeURIComponent(username),
      password: decodeURIComponent(password),
    })
    .attach();

  /** A connected pg-boss queue in the run's schema, with the policies. */
  async function open(
    name: string,
    policies: Record<string, 'exclusive'> = {},
  ): Promise<PgBossQueue> {
    const queue = PgBossQueue.create(name).database(database).pgboss({ schema, policies }).attach();
    await queue.connect();
    return queue;
  }

  afterAll(async () => {
    await Promise.allSettled(queues.list().map((q) => q.close()));
    await database.native.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await database.close();
    queues.$testReset();
    sqls.$testReset();
  });

  it('[4.1.1] a key on a queue that is not exclusive is a developer error', async () => {
    const queue = await open('plain');
    const error = await queue
      .add('mails.send-plain', { data: {}, key: 'k' })
      .catch((e: unknown) => e);
    expect((error as DeveloperError).code).toBe('leyyo.queue.pgboss.key-needs-exclusive');
  });

  it('[4.1.2] a queue that exists with another policy is a developer error', async () => {
    const plain = await open('first');
    await plain.add('mails.send-twice', { data: {} });
    const exclusive = await open('second', { 'mails.send-twice': 'exclusive' });
    const error = await exclusive
      .add('mails.send-twice', { data: {}, key: 'k' })
      .catch((e: unknown) => e);
    expect((error as DeveloperError).code).toBe('leyyo.queue.pgboss.policy-mismatch');
  });
});
