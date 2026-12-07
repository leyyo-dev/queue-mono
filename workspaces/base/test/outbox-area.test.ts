import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, config, connections, logger, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { OUTBOX_EVENT_ID_HEADER, outboxes } from '@leyyo/outbox';
import { QUEUE_OUTBOX_SUNSET, queues } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import { sqls } from '@leyyo/sql';
import { SqlSqlite } from '@leyyo/sql-sqlite';

afterEach(async () => {
  vi.unstubAllEnvs();
  logger.$testReset();
  for (const q of queues.list()) {
    await q.close();
  }
  for (const db of sqls.list()) {
    await db.close();
  }
  connections.$testReset();
  queues.$testReset();
  sqls.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** A database of customers in memory, with the table the tests write a customer to. */
async function records(): Promise<SqlSqlite> {
  const db = SqlSqlite.create('records').configure({ file: ':memory:' }).attach();
  await db.connect();
  await db.execute('CREATE TABLE customers (id TEXT PRIMARY KEY, email TEXT NOT NULL)');
  return db;
}

describe('jobs added in a transaction go into the outbox of @leyyo/outbox', () => {
  test('[queue-t297] a job added in a transaction goes into the outbox main and reaches the queue after the commit, with its event id and the correlation of the call', async () => {
    vi.stubEnv('DEPLOY_ENV', 'test');
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs').configure({}).attach();
    await queue.connect();
    let id = '';
    await asl.run('call', async () => {
      asl.setCorrelationId('corr-297');
      await db.transaction(async (tx) => {
        await tx.execute('INSERT INTO customers (id, email) VALUES (?, ?)', ['c1', 'a@b.c']);
        id = await queue.add('emails.send-welcome', { data: { customer: 'c1' } }, { tx });
      });
      await assert.rejects(
        db.transaction(async (tx) => {
          await queue.add('emails.send-welcome', { data: { customer: 'lost' } }, { tx });
          throw new TypeError('the record fails');
        }),
        TypeError,
      );
    });
    assert.equal(queue.native.size, 0, 'nothing reaches the queue in the transaction');
    assert.equal(await outboxes.get().runOnce(), 1);
    const [job, ...others] = [...queue.native.values()];
    assert.ok(job !== undefined);
    assert.equal(others.length, 0);
    testMatch.like(job, { queue: 'emails.send-welcome', wire: { value: '{"customer":"c1"}' } });
    assert.equal(job.wire.headers[OUTBOX_EVENT_ID_HEADER], id);
    assert.equal(Object.values(job.wire.headers).includes('corr-297'), true);
  });

  test('[queue-t298] .outbox(name) sends the jobs into that outbox; a name never attached fails the caller', async () => {
    vi.stubEnv('DEPLOY_ENV', 'test');
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const billing = outboxes.attachMemory('billing');
    const queue = QueueMemory.create('jobs').configure({}).outbox('billing').attach();
    await queue.connect();
    await db.transaction(async (tx) => {
      await queue.add('billing.send-invoice', { data: 1, key: 'order-1' }, { tx });
    });
    testMatch.same(await billing.stats(), { backlog: 1, parked: 0 });
    assert.equal(outboxes.find(), undefined, 'the outbox main was never made');
    assert.equal(await billing.runOnce(), 1);
    assert.equal(queue.native.size, 1);
    const other = QueueMemory.create('other').configure({}).outbox('nowhere').attach();
    await other.connect();
    await db.transaction(async (tx) => {
      assert.equal(
        await testTool.rejectionCodeOf(other.add('billing.send-invoice', { data: 2 }, { tx })),
        'leyyo.outbox.unknown',
      );
    });
  });

  test('[queue-t299] .outbox({ sql }) still keeps its own table, with a developer warning that names its sunset', () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    // eslint-disable-next-line @typescript-eslint/no-deprecated -- the deprecated form is what is tested
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    // eslint-disable-next-line @typescript-eslint/no-deprecated -- the deprecated form is what is tested
    assert.ok(queue.outbox !== undefined);
    const warned = lines.filter((l) => l.error?.code === 'leyyo.queue.outbox.table');
    assert.equal(warned.length, 1);
    assert.equal(warned[0]?.error?.params?.['sunset'], QUEUE_OUTBOX_SUNSET);
  });
});
