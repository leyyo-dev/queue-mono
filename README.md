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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

_Shared infrastructure for enqueuing and processing background jobs._

🟩 leyyo
🟩 monorepo

🟦 typescript

🟥 x-monorepo

# @leyyo/queue-mono

Job queues of the Leyyo platform for Node.js: the queue base and its drivers. A queue connection
is named; it opens at bootstrap when a worker takes jobs from it or it is eager (the memory queue of the
tests is by default), otherwise on its first add, and closes at shutdown. Every job is taken by one worker of all the
instances of a service; a failed job is tried again with a wait, and after its last try it stays
`failed` in the queue. Jobs may be delayed and prioritized; adding writes the correlation id and
the data version as headers, and every job runs in a context of its own. Events go through a
broker (leyyo/broker-mono), signals every instance must see through pub/sub (leyyo/pubsub-mono).
Each workspace versions on its own.

| Workspace                                                                       | Package                                                                      | What it is                                                         |
| ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| [base](https://github.com/leyyo-dev/queue-mono/tree/main/workspaces/base)       | [`@leyyo/queue`](https://www.npmjs.com/package/@leyyo/queue)                 | the queue base and a memory queue                                  |
| [testing](https://github.com/leyyo-dev/queue-mono/tree/main/workspaces/testing) | [`@leyyo/queue-testing`](https://www.npmjs.com/package/@leyyo/queue-testing) | the shared driver tests, on Vitest; a dev dependency of tests only |
| [bullmq](https://github.com/leyyo-dev/queue-mono/tree/main/workspaces/bullmq)   | [`@leyyo/queue-bullmq`](https://www.npmjs.com/package/@leyyo/queue-bullmq)   | BullMQ in Redis, on the ioredis of `@leyyo/cache-ioredis`          |
| [pgboss](https://github.com/leyyo-dev/queue-mono/tree/main/workspaces/pgboss)   | [`@leyyo/queue-pgboss`](https://www.npmjs.com/package/@leyyo/queue-pgboss)   | pg-boss in PostgreSQL, on a database of `@leyyo/sql-postgres`      |
| [aws](https://github.com/leyyo-dev/queue-mono/tree/main/workspaces/aws)         | [`@leyyo/queue-aws`](https://www.npmjs.com/package/@leyyo/queue-aws)         | Amazon SQS, through the AWS SDK                                    |
| [qstash](https://github.com/leyyo-dev/queue-mono/tree/main/workspaces/qstash)   | [`@leyyo/queue-qstash`](https://www.npmjs.com/package/@leyyo/queue-qstash)   | Upstash QStash: jobs pushed to a route of `@leyyo/server`          |

pg-boss is the default driver. BullMQ needs a Redis that keeps its data (AOF), never the cache
Redis, which loses everything when it restarts.

A driver loads its library only when its connection opens, so importing it loads none. The library
is re-exported from the driver's `/sdk` entry only, never from its main entry: a project that
imported `bullmq` from `@leyyo/queue-bullmq`, `pgboss` from `@leyyo/queue-pgboss` or `sqs` from
`@leyyo/queue-aws` imports it from `@leyyo/queue-bullmq/sdk`, `@leyyo/queue-pgboss/sdk` or
`@leyyo/queue-aws/sdk` (breaking; queue-t224, queue-t229).

The reasons behind the design of the base and of each driver are in `docs/design.md`.

## Commands

| Command                    | What it does                                                                    |
| -------------------------- | ------------------------------------------------------------------------------- |
| `npm run check`            | typecheck, lint, format check, knip and the tests                               |
| `npm run build`            | builds every workspace into its `dist/`                                         |
| `npm test`                 | runs the tests; a driver's suite runs only when its server is given (see below) |
| `npm run fix`              | formats and fixes lint problems                                                 |
| `leyyo commit "<message>"` | commits everything, raising the version of every workspace when needed          |
| `leyyo publish`            | pushes, tests, builds and publishes every workspace the registry lacks          |

The BullMQ suite runs when `QUEUE_BULLMQ_URL` is set, the pg-boss suite when `QUEUE_PGBOSS_HOST`
is (with `_PORT`, `_DATABASE`, `_USER`, `_PASSWORD`), the SQS suite when `QUEUE_AWS_ENDPOINT` is
(ElasticMQ).
