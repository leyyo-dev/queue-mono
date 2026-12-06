import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, config, connections, DeveloperError, Input, logger, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  Dispatcher,
  Enqueue,
  enqueued,
  QUEUE_OUTBOX_TABLE,
  QueueHost,
  type DispatchOptions,
  QueueUnavailableError,
  queues,
  workers,
  type WireJob,
} from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import { sqls, SqlUnavailableError } from '@leyyo/sql';
import { SqlSqlite } from '@leyyo/sql-sqlite';
import { FlakyQueue } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  logger.$testReset();
  await workers.stop();
  for (const q of queues.list()) {
    await q.outbox?.stop();
    await q.close();
  }
  for (const db of sqls.list()) {
    await db.close();
  }
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  sqls.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

@Dispatcher({ connection: 'jobs' })
class WelcomeDispatcher {
  @Enqueue('emails.send-welcome')
  @Input('string')
  sendWelcome(data: string, options?: DispatchOptions): Promise<string> {
    return enqueued(data, options);
  }
}

/** A database of customers in memory, with the table the tests write a customer to. */
async function records(): Promise<SqlSqlite> {
  const db = SqlSqlite.create('records').configure({ file: ':memory:' }).attach();
  await db.connect();
  await db.execute('CREATE TABLE customers (id TEXT PRIMARY KEY, email TEXT NOT NULL)');
  return db;
}

/** The rows of the outbox, oldest first. */
async function outboxRows(db: SqlSqlite): Promise<Record<string, unknown>[]> {
  const found = await db.execute(
    `SELECT id, connection, queue, job, attempts, retry_at, parked_at, failure, claimed_by FROM ${QUEUE_OUTBOX_TABLE} ORDER BY created_at, id`,
  );
  return found.rows;
}

describe('jobs added in the transaction of a record', () => {
  test('[queue-t281] a job added in a committed transaction waits in the outbox, and the relay adds it to the queue with the correlation of the call and deletes it', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    const outbox = queue.outbox;
    assert.ok(outbox !== undefined);
    // The first round creates the table, outside any transaction.
    assert.equal(await outbox.runOnce(), 0);
    let id = '';
    await asl.run('call', async () => {
      asl.setCorrelationId('corr-281');
      await db.transaction(async (tx) => {
        await tx.execute('INSERT INTO customers (id, email) VALUES (?, ?)', ['c1', 'a@b.c']);
        id = await queue.add('emails.send-welcome', { data: { customer: 'c1' } }, { tx });
      });
    });
    assert.equal(queue.native.size, 0);
    const rows = await outboxRows(db);
    testMatch.like(rows, [{ id, connection: 'jobs', queue: 'emails.send-welcome', attempts: 0 }]);
    assert.equal(await outbox.runOnce(), 1);
    testMatch.same(await outboxRows(db), []);
    const jobs = [...queue.native.values()];
    assert.equal(jobs.length, 1);
    testMatch.like(jobs[0], { queue: 'emails.send-welcome', wire: { value: '{"customer":"c1"}' } });
    const wire = JSON.parse(String(rows[0]?.['job'])) as WireJob;
    assert.equal(Object.values(wire.headers).includes('corr-281'), true);
  });

  test('[queue-t282] a job added in a transaction that rolls back is gone with the record', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    await queue.outbox?.runOnce();
    const failure = new DeveloperError('test.rolled-back');
    const error = await testTool.rejectionOf(
      db.transaction(async (tx) => {
        await tx.execute('INSERT INTO customers (id, email) VALUES (?, ?)', ['c1', 'a@b.c']);
        await queue.add('emails.send-welcome', { data: { customer: 'c1' } }, { tx });
        throw failure;
      }),
    );
    assert.equal(error, failure);
    testMatch.same((await db.execute('SELECT id FROM customers')).rows, []);
    testMatch.same(await outboxRows(db), []);
    assert.equal(await queue.outbox?.runOnce(), 0);
    assert.equal(queue.native.size, 0);
  });

  test('[queue-t283] with the queue down the record and its job are saved; the relay stops its round without counting a failure and adds the job once the queue is back', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = FlakyQueue.flaky('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    queue.isDropped = true;
    // Without a transaction the add fails as before.
    const direct = await testTool.rejectionOf(
      queue.add('emails.send-welcome', { data: { customer: 'c0' } }),
    );
    assert.ok(direct instanceof QueueUnavailableError);
    await db.transaction(async (tx) => {
      await tx.execute('INSERT INTO customers (id, email) VALUES (?, ?)', ['c1', 'a@b.c']);
      await queue.add('emails.send-welcome', { data: { customer: 'c1' } }, { tx });
    });
    testMatch.same((await db.execute('SELECT id FROM customers')).rows, [{ id: 'c1' }]);
    const error = await testTool.rejectionOf(queue.outbox?.runOnce() ?? Promise.resolve(0));
    assert.ok(error instanceof QueueUnavailableError);
    // Given back, not counted.
    testMatch.like(await outboxRows(db), [{ attempts: 0, claimed_by: null, failure: null }]);
    queue.isDropped = false;
    assert.equal(await queue.outbox?.runOnce(), 1);
    testMatch.same(await outboxRows(db), []);
    testMatch.like([...queue.native.values()], [{ wire: { value: '{"customer":"c1"}' } }]);
  });

  test('[queue-t284] without a transaction a job goes to the queue at once, also on a connection with an outbox', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    await queue.outbox?.runOnce();
    const id = await queue.add('emails.send-welcome', { data: { customer: 'c1' } });
    assert.equal(queue.native.has(id), true);
    testMatch.same(await outboxRows(db), []);
    const plain = QueueMemory.create('plain').configure({}).attach();
    await plain.connect();
    assert.equal(plain.outbox, undefined);
    const other = await plain.add('emails.send-welcome', { data: 1 });
    assert.equal(plain.native.has(other), true);
  });

  test('[queue-t285] a transaction on a connection without an outbox, a wrong table and a job the queue refuses fail the caller at once', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const plain = QueueMemory.create('plain').configure({}).attach();
    await plain.connect();
    await db.transaction(async (tx) => {
      assert.equal(
        await testTool.rejectionCodeOf(plain.add('emails.send-welcome', { data: 1 }, { tx })),
        'leyyo.queue.no-outbox',
      );
    });
    assert.equal(
      testTool.codeOf(() =>
        QueueMemory.create('wrong')
          .configure({})
          .outbox({ sql: 'records', table: 'Jobs;' })
          .attach(),
      ),
      'leyyo.queue.outbox-invalid',
    );
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    await queue.outbox?.runOnce();
    const code = await testTool.rejectionCodeOf(
      db.transaction(async (tx) => {
        await tx.execute('INSERT INTO customers (id, email) VALUES (?, ?)', ['c1', 'a@b.c']);
        await queue.add(
          'emails.send-welcome',
          { data: 1, headers: { 'data-version': '2' } },
          { tx },
        );
      }),
    );
    assert.equal(code, 'leyyo.queue.reserved-header');
    testMatch.same((await db.execute('SELECT id FROM customers')).rows, []);
    testMatch.same(await outboxRows(db), []);
  });

  test('[queue-t286] a job the queue refuses otherwise counts an attempt, waits and is parked after its last one; the others go on', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = FlakyQueue.flaky('jobs')
      .configure({})
      .outbox({ sql: 'records', maxAttempts: 2, retryMs: 0 })
      .attach();
    await queue.connect();
    await queue.outbox?.runOnce();
    await db.transaction(async (tx) => {
      await queue.add('emails.send-welcome', { data: 'bad' }, { tx });
      await queue.add('emails.send-welcome', { data: 'good' }, { tx });
    });
    const lines = logger.$testCapture();
    // The first job's add is refused by the server with an error of its own (not a 503).
    const refuse = vi
      .spyOn(
        queue as unknown as { enqueue: (q: string, j: WireJob[]) => Promise<string[]> },
        'enqueue',
      )
      .mockImplementation((_q: string, jobs: WireJob[]) =>
        jobs[0]?.value === '"bad"'
          ? Promise.reject(new DeveloperError('test.refused'))
          : Promise.resolve(['ok']),
      );
    assert.equal(await queue.outbox?.runOnce(), 1);
    testMatch.like(await outboxRows(db), [
      { attempts: 1, failure: 'DeveloperError', parked_at: null },
    ]);
    assert.equal(await queue.outbox?.runOnce(), 0);
    testMatch.like(await outboxRows(db), [{ attempts: 2 }]);
    const [parked] = await outboxRows(db);
    assert.equal(typeof parked?.['parked_at'], 'number');
    // Parked: never added again.
    assert.equal(await queue.outbox?.runOnce(), 0);
    assert.equal(refuse.mock.calls.length, 3);
    assert.equal(
      lines.filter((l) => l.message === 'an outbox job failed too often and is parked').length,
      1,
    );
  });

  test('[queue-t287] QueueHost starts the relay of a connection with an outbox and stops it at shutdown; a dispatcher adds in the transaction too', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs')
      .configure({})
      .outbox({ sql: 'records', intervalMs: 10 })
      .attach();
    const outbox = queue.outbox;
    assert.ok(outbox !== undefined);
    const host = new QueueHost();
    try {
      await host.connect();
      assert.equal(outbox.isRunning, true);
      await vi.waitFor(async () => {
        await outboxRows(db);
      });
      await db.transaction(async (tx) => {
        await queue.add('emails.send-welcome', { data: 'c1' }, { tx });
        await new WelcomeDispatcher().sendWelcome('c2', { tx, priority: 1 });
      });
      await vi.waitFor(
        () => {
          testMatch.same([...queue.native.values()].map((j) => j.wire.value).sort(), [
            '"c1"',
            '"c2"',
          ]);
        },
        { timeout: 2000 },
      );
    } finally {
      await host.close();
    }
    assert.equal(outbox.isRunning, false);
  });

  test('[queue-t292] a stuck outbox round does not hold workers or connections open', async () => {
    config.load({ sources: [testTool.source()] });
    await records();
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    const outbox = queue.outbox;
    assert.ok(outbox);
    const round = Promise.withResolvers<number>();
    vi.spyOn(outbox, 'runOnce').mockReturnValueOnce(round.promise);
    const stopWorkers = vi.spyOn(workers, 'stop');
    const closeQueue = vi.spyOn(queue, 'close');
    const host = new QueueHost();

    await host.connect();
    try {
      await host.close({ stage: 'shutdown', timeoutMs: 90, signal: new AbortController().signal });
      assert.equal(outbox.isRunning, true);
      assert.equal(stopWorkers.mock.calls.length, 1);
      assert.equal(closeQueue.mock.calls.length, 1);
    } finally {
      round.resolve(0);
      await outbox.stop();
      stopWorkers.mockRestore();
      closeQueue.mockRestore();
    }
  });

  test('[queue-t293] an outbox claim that finishes after stop gives the job back unsent', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    const outbox = queue.outbox;
    assert.ok(outbox);
    await outbox.runOnce();
    await db.transaction(async (tx) => {
      await queue.add('emails.send-welcome', { data: 'late' }, { tx });
    });

    const claimed = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const execute = db.execute.bind(db);
    const statements = vi.spyOn(db, 'execute').mockImplementation(async (sql, params) => {
      const result = await execute(sql, params);
      if (sql.includes('SET claimed_by =') && sql.includes('claimed_until <=')) {
        claimed.resolve(undefined);
        await release.promise;
      }
      return result;
    });

    outbox.start();
    try {
      await claimed.promise;
      await outbox.stop(10);
    } finally {
      release.resolve(undefined);
      await outbox.stop();
      statements.mockRestore();
    }

    assert.equal(queue.native.size, 0);
    const rows = await outboxRows(db);
    assert.equal(rows.length, 1);
    // Released, not left claimed: the next round takes it without waiting for the lease.
    assert.equal(rows[0]?.['claimed_by'], null);

    assert.equal(await outbox.runOnce(), 1);
    assert.equal(queue.native.size, 1);
    assert.equal((await outboxRows(db)).length, 0);
  });

  test('[queue-t294] a stop during the send of an outbox job deletes the sent job, never sends it twice', async () => {
    config.load({ sources: [testTool.source()] });
    const db = await records();
    const queue = QueueMemory.create('jobs').configure({}).outbox({ sql: 'records' }).attach();
    await queue.connect();
    const outbox = queue.outbox;
    assert.ok(outbox);
    await db.transaction(async (tx) => {
      await queue.add('emails.send-welcome', { data: 'in-flight' }, { tx });
    });

    const sending = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const driver = queue as unknown as {
      enqueue(queue: string, jobs: readonly unknown[]): Promise<string[]>;
    };
    const enqueue = driver.enqueue.bind(queue);
    const sends = vi.spyOn(driver, 'enqueue').mockImplementation(async (name, jobs) => {
      sending.resolve(undefined);
      await release.promise;
      return enqueue(name, jobs);
    });

    outbox.start();
    try {
      await sending.promise;
      await outbox.stop(10);
    } finally {
      release.resolve(undefined);
      await outbox.stop();
    }

    assert.equal(sends.mock.calls.length, 1);
    assert.equal(queue.native.size, 1);
    testMatch.same(await outboxRows(db), []);
    sends.mockRestore();
    const clock = vi.spyOn(Date, 'now').mockReturnValue(Date.now() + 120_000);
    try {
      assert.equal(await outbox.runOnce(), 0);
      assert.equal(queue.native.size, 1);
    } finally {
      clock.mockRestore();
    }
  });

  test('[queue-t288] an open that fails on the connection of another area names the queue connection, with that error as its cause', async () => {
    config.load({ sources: [testTool.source()] });
    const queue = FlakyQueue.flaky('mails').configure({}).attach();
    queue.failOpen = new SqlUnavailableError({ database: 'main', op: 'connect' });
    const error = await testTool.rejectionOf(queue.connect());
    assert.ok(error instanceof QueueUnavailableError);
    testMatch.like(error, {
      message: 'Queue connection mails is unavailable (connect)',
      params: { queue: 'mails', op: 'connect' },
    });
    assert.match(
      String(error.stack),
      /Caused by: SqlUnavailableError: SQL database main is unavailable/,
    );
  });
});
