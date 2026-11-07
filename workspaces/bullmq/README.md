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

░██                 ░██░██
░██                 ░██░██
░████████ ░██    ░██░██░██░█████████████  ░████████
░██    ░██░██    ░██░██░██░██   ░██   ░██░██    ░██
░██    ░██░██    ░██░██░██░██   ░██   ░██░██    ░██
░███   ░██░██   ░███░██░██░██   ░██   ░██░██   ░███
░██░█████  ░█████░██░██░██░██   ░██   ░██ ░█████░██
                                                ░██
                                                ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/queue-bullmq

The BullMQ driver of the Leyyo job queue: jobs in Redis, on a connection of
`@leyyo/cache-ioredis`. BullMQ takes ioredis as a peer, so the process keeps one copy of it.

Redis is a cache only: without a disk, a restart loses every job in it. Run BullMQ on a Redis kept
for it, with persistence (`appendonly yes`), never on the cache Redis; `@leyyo/queue-pgboss` is the
default driver.

```bash
npm install @leyyo/core @leyyo/cache @leyyo/cache-ioredis @leyyo/queue @leyyo/queue-bullmq
```

```ts
IoRedisCache.create('main').ioredis({ url }).attach();
BullMqQueue.create().redis('main').bullmq({ prefix: 'orders' }).attach(); // `default` when left out
```

- Adding and reading jobs use the Redis connection itself; every worker gets a copy of it that
  waits for jobs without a retry limit, and BullMQ copies that once more for its blocking reads.
  The Redis connection is opened first when it is not; closing the queue leaves it open.
- `.bullmq({ prefix })` is the first part of every BullMQ key (`bull` by default).
- Retries, waits, delays and priorities are BullMQ's own. BullMQ runs a lower priority number
  first, so a Leyyo priority `p` is sent as `MAX_PRIORITY + 1 - p`.
- A unique `key` is BullMQ's simple deduplication (`deduplication: { id: key }`), held until the
  job completes or fails. Its throttle and debounce modes are not part of `key`; use BullMQ for them.
- A job that fails for good stays in BullMQ's failed set; progress is kept (`hasProgress`).
- `bullmq` is re-exported for what Leyyo does not offer: `import { bullmq } from '@leyyo/queue-bullmq'`.
