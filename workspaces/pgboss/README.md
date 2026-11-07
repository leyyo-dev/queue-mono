<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
 ░████████░██    ░██ ░███████ ░██    ░██ ░███████
░██    ░██░██    ░██░██    ░██░██    ░██░██    ░██
░██    ░██░██    ░██░█████████░██    ░██░█████████
░██   ░███░██   ░███░██       ░██   ░███░██
 ░█████░██ ░█████░██ ░███████  ░█████░██ ░███████
       ░██
       ░██

                    ░██
                    ░██
░████████  ░████████░████████  ░███████  ░███████░███████
░██    ░██░██    ░██░██    ░██░██    ░██░██     ░██
░██    ░██░██    ░██░██    ░██░██    ░██ ░███████░███████
░███   ░██░██   ░███░███   ░██░██    ░██       ░██     ░██
░██░█████  ░█████░██░██░█████  ░███████  ░███████░███████
░██              ░██
░██        ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/queue-pgboss

The pg-boss driver of the Leyyo job queue: jobs in PostgreSQL, on a database of
`@leyyo/sql-postgres`, for services that have PostgreSQL and no Redis. pg-boss runs its statements
through the database's pool.

```bash
npm install @leyyo/core @leyyo/sql @leyyo/sql-postgres @leyyo/queue @leyyo/queue-pgboss
```

```ts
PostgresDatabase.create('main').sql({ host, database, user, password }).attach();
PgBossQueue.create().database('main').pgboss({ schema: 'jobs' }).attach(); // `default` when left out
```

- `connect` opens the database when it is not open and starts pg-boss, which creates or updates
  its tables in its schema (`pgboss` by default). Closing the queue stops pg-boss and leaves the
  database open. A queue is created the first time it is used.
- `.pgboss({ policies })` gives a queue a pg-boss policy (`standard` by default):
  `{ 'emails.send-welcome': 'exclusive' }`. Jobs with a unique `key` go only to an `exclusive`
  queue (the key is pg-boss's `singletonKey`; the id of the job that holds it is looked up and
  answered). There every job should carry a key: pg-boss lets one unkeyed job wait or run at a
  time. A queue that exists with another policy is refused; pg-boss cannot change it.
- Workers look for jobs every `pollingIntervalSeconds` (2 by default, at least 0.5).
- Retry waits are whole seconds, rounded up; with `isBackoff` pg-boss adds some jitter.
- A job that fails at once (`ValidationError`) is cancelled; `getJob` reports a cancelled job as
  `failed`. pg-boss keeps no progress (`hasProgress` is `false`).
- Job ids are UUIDs.
- `pg-boss` is re-exported for what Leyyo does not offer: `import { pgboss } from '@leyyo/queue-pgboss'`.
