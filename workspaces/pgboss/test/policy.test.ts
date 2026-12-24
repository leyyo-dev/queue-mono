import { afterAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import type { DeveloperError } from '@leyyo/core';
import { queues } from '@leyyo/queue';
import { QueuePgboss } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { server } from './server.ts';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when QUEUE_PGBOSS_HOST is set; skipped otherwise. The queues share
// the attached connection of the run, which drops the run's schema at the end.
const schema = `p${String(process.pid)}x${String(Date.now())}`;

describe.skipIf(server === undefined)('policies', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-pgboss',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });
  const options = server ?? { host: '', database: '', user: '' };
  const database = SqlPostgres.create(`${schema}-db`).configure(options).attach();

  /** A connected pg-boss queue in the run's schema, with the policies. */
  async function open(
    name: string,
    policies: Record<string, 'exclusive'> = {},
  ): Promise<QueuePgboss> {
    await database.connect();
    const queue = QueuePgboss.create(name)
      .configure({ ...options, schema, policies })
      .attach();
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

  test('[queue-t151] a key on a queue that is not exclusive is a developer error', async () => {
    const queue = await open('plain');
    const error = await queue
      .add('mails.send-plain', { data: {}, key: 'k' })
      .catch((e: unknown) => e);
    assert.equal((error as DeveloperError).code, 'leyyo.queue.pgboss.key-needs-exclusive');
  });

  test('[queue-t193] the policies of .policies() on the setup make a queue exclusive', async () => {
    await database.connect();
    const queue = QueuePgboss.create('by-setup')
      .configure({ ...options, schema })
      .policies({ 'mails.send-keyed': 'exclusive' })
      .attach();
    await queue.connect();
    const id = await queue.add('mails.send-keyed', { data: {}, key: 'k' });
    assert.equal(typeof id, 'string');
  });

  test('[queue-t152] a queue that exists with another policy is a developer error', async () => {
    const plain = await open('first');
    await plain.add('mails.send-twice', { data: {} });
    const exclusive = await open('second', { 'mails.send-twice': 'exclusive' });
    const error = await exclusive
      .add('mails.send-twice', { data: {}, key: 'k' })
      .catch((e: unknown) => e);
    assert.equal((error as DeveloperError).code, 'leyyo.queue.pgboss.policy-mismatch');
  });

  test('[queue-t153] a debounced key on a queue that is not standard is a developer error', async () => {
    const queue = await open('debounced', { 'mails.send-digest': 'exclusive' });
    const error = await queue
      .add('mails.send-digest', { data: {}, key: 'k', debounceMs: 1000 })
      .catch((e: unknown) => e);
    assert.equal((error as DeveloperError).code, 'leyyo.queue.pgboss.debounce-needs-standard');
  });

  test('[queue-t154] a queue expires a running job a minute after jobTimeoutMs and its grace, with a heartbeat of 30 seconds by default', async () => {
    await database.connect();
    const queue = QueuePgboss.create('limits')
      .configure({ ...options, schema, jobTimeoutMs: 120_000, heartbeatSeconds: 60 })
      .attach();
    await queue.connect();
    await queue.add('mails.send-limited', { data: {} });
    const found = await queue.native.getQueue('mails.send-limited');
    // 120 s, 6 s of grace (5 %) and the minute.
    assert.equal(found?.expireInSeconds, 186);
    assert.equal(found.heartbeatSeconds, 60);
    // A queue made with other limits takes the current ones: the default heartbeat, then none.
    const later = QueuePgboss.create('limits-later')
      .configure({ ...options, schema, jobTimeoutMs: 60_000 })
      .attach();
    await later.connect();
    await later.add('mails.send-limited', { data: {} });
    const updated = await later.native.getQueue('mails.send-limited');
    assert.equal(updated?.expireInSeconds, 123);
    assert.equal(updated.heartbeatSeconds, 30);
    const off = QueuePgboss.create('limits-off')
      .configure({ ...options, schema, jobTimeoutMs: 60_000, heartbeatSeconds: 0 })
      .attach();
    await off.connect();
    await off.add('mails.send-limited', { data: {} });
    const unbeaten = await off.native.getQueue('mails.send-limited');
    assert.equal(unbeaten?.heartbeatSeconds ?? null, null);
  }, 30_000);
});
