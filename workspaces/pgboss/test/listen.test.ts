import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { queues } from '@leyyo/queue';
import { QueuePgboss } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { server } from './server.ts';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when QUEUE_PGBOSS_HOST is set; skipped otherwise. Every test keeps
// its tables in a schema of its own and drops it at the end.

/** The listening client of a queue, as pg gives it. */
interface Listening {
  readonly processID: number;
}

const listenerOf = (queue: QueuePgboss): Listening | undefined =>
  (queue as unknown as { _listener: Listening | undefined })._listener;

const poolOf = (queue: QueuePgboss): { connect: (...args: unknown[]) => Promise<unknown> } =>
  (
    queue as unknown as {
      _database: { native: { connect: (...args: unknown[]) => Promise<unknown> } };
    }
  )._database.native;

afterEach(() => {
  vi.restoreAllMocks();
  queues.$testReset();
  sqls.$testReset();
});

describe.skipIf(server === undefined)('the listener of added jobs', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-pgboss',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });
  const options = server ?? { host: '', database: '', user: '' };

  /** Runs a test on a queue in a schema of its own, dropped at the end. */
  async function withQueue(
    name: string,
    test: (queue: QueuePgboss, admin: SqlPostgres) => Promise<void>,
    beforeOpen?: (queue: QueuePgboss) => void,
  ): Promise<void> {
    const schema = `${name}${String(process.pid)}x${String(Date.now())}`;
    const admin = SqlPostgres.create(`${schema}-admin`).configure(options).$leyyo.build();
    await admin.connect();
    const queue = QueuePgboss.create(schema)
      .configure({ ...options, schema, pollingIntervalSeconds: 0.5 })
      .attach();
    beforeOpen?.(queue);
    try {
      await queue.connect();
      await test(queue, admin);
    } finally {
      await queue.close();
      await admin.native.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      await admin.close();
    }
  }

  test('[queue-t149] a listener that breaks, and cannot be taken again at once, comes back later', async () => {
    await withQueue('l', async (queue, admin) => {
      const first = listenerOf(queue);
      assert.notEqual(first, undefined);
      // The first try to listen again fails: the pool gives no client. Only a call without a
      // callback is the listener's; the queries of pg-boss pass one.
      const pool = poolOf(queue);
      const take = pool.connect.bind(pool);
      let isFailing = true;
      pool.connect = (...args: unknown[]) => {
        if (isFailing && args.length === 0) {
          isFailing = false;
          return Promise.reject(new Error('pool exhausted'));
        }
        return take(...args);
      };
      await admin.native.query('SELECT pg_terminate_backend($1)', [first?.processID]);
      // Another client listens: the old one broke, the first new one could not be taken.
      await vi.waitFor(
        () => {
          const id = listenerOf(queue)?.processID;
          assert.ok(id !== undefined && id !== first?.processID);
        },
        { timeout: 15_000, interval: 100 },
      );
    });
  }, 60_000);

  test('[queue-t150] a listener that cannot start never fails the open; it listens later', async () => {
    const listen = vi
      .spyOn(QueuePgboss.prototype as unknown as { _listen: () => Promise<void> }, '_listen')
      .mockRejectedValueOnce(new Error('pool exhausted'));
    await withQueue('o', async (queue) => {
      assert.equal(queue.isConnected, true);
      await vi.waitFor(
        () => {
          assert.notEqual(listenerOf(queue), undefined);
        },
        { timeout: 15_000, interval: 100 },
      );
      assert.ok(listen.mock.calls.length > 1);
    });
  }, 60_000);
});
