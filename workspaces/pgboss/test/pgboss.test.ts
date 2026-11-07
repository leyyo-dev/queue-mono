import { describe } from 'vitest';
import { queueSuite } from '@leyyo/queue/testing';
import { PgBossQueue } from '@leyyo/queue-pgboss';
import { PostgresDatabase } from '@leyyo/sql-postgres';

// Runs against a real server when QUEUE_PG_URL is set (`postgres://user:password@host:5432/db`);
// skipped otherwise. Every run keeps its tables in a schema of its own and drops it at the end.
const url = process.env['QUEUE_PG_URL'];

describe.skipIf(url === undefined)('[2] pgboss', () => {
  queueSuite(
    2,
    async (prefix) => {
      const { hostname, port, pathname, username, password } = new URL(url ?? '');
      const database = PostgresDatabase.create(`${prefix}-db`)
        .sql({
          host: hostname,
          port: Number(port || '5432'),
          database: pathname.slice(1),
          user: decodeURIComponent(username),
          password: decodeURIComponent(password),
        })
        .attach();
      const queue = PgBossQueue.create(prefix)
        .database(database)
        .pgboss({
          schema: prefix,
          pollingIntervalSeconds: 0.5,
          policies: { [`${prefix}.unique-mail`]: 'exclusive' },
        })
        .attach();
      await queue.connect();
      return {
        queue,
        dispose: async () => {
          await database.native.query(`DROP SCHEMA IF EXISTS "${prefix}" CASCADE`);
          await database.close();
        },
      };
    },
    20_000,
  );
});
