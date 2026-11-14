import { testTool } from '@leyyo/core/testing';
import type { SqlPostgresOptions } from '@leyyo/sql-postgres';

const env = testTool.envOf('QUEUE_PGBOSS');
const fallback = testTool.envOf('SQL_POSTGRES');

/** A key of the tests: `QUEUE_PGBOSS_*`, else `SQL_POSTGRES_*`, as the config falls back. */
const key = (field: string): string | undefined => env[field] ?? fallback[field];

const host = key('host');

/**
 * The server of the tests, from `QUEUE_PGBOSS_*` (`dsr.7.1`) with the fallback of the config to
 * `SQL_POSTGRES_*`; the password is read only from `QUEUE_PGBOSS_PASSWORD`, like a secret of the
 * config. `undefined` without a host, and the suites against a server are skipped.
 */
export const server: SqlPostgresOptions | undefined =
  host === undefined
    ? undefined
    : {
        host,
        port: Number(key('port') ?? '5432'),
        database: key('database') ?? 'postgres',
        user: key('user') ?? 'postgres',
        password: env['password'],
      };
