import { describe } from 'vitest';
import { queueSuite } from '@leyyo/queue-testing';
import { QueuePgboss } from '@leyyo/queue-pgboss';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { server } from './server.ts';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when QUEUE_PGBOSS_HOST is set (with `_PORT`, `_DATABASE`, `_USER`,
// `_PASSWORD`); skipped otherwise. Every run keeps its tables in a schema of its own and drops it
// at the end. The queue opens its own connection; the cleanup opens another.
describe.skipIf(server === undefined)('pgboss', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-pgboss',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });
  queueSuite(
    2,
    async (prefix) => {
      const options = server ?? { host: '', database: '', user: '' };
      const queue = QueuePgboss.create(prefix)
        .configure({
          ...options,
          schema: prefix,
          pollingIntervalSeconds: 0.5,
          policies: { [`${prefix}.unique-mail`]: 'exclusive' },
        })
        .attach();
      await queue.connect();
      return {
        queue,
        readsWaiting: true,
        dispose: async () => {
          const database = SqlPostgres.create(`${prefix}-db`).configure(options).$leyyo.build();
          await database.connect();
          await database.native.query(`DROP SCHEMA IF EXISTS "${prefix}" CASCADE`);
          await database.close();
        },
      };
    },
    20_000,
  );
});
