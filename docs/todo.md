# Later phases

- [1][low] **Unique keys in time windows**: one job per key for a while (BullMQ throttle with
  `ttl`, debounce with `extend` / `replace`; pg-boss `singletonSeconds`, `sendDebounced`). Their
  windows are counted differently (from the first add in BullMQ, in clock slots in pg-boss), so
  they stay each driver's own until a use needs one meaning.
- [2][low] **SQS FIFO queues**: ordered queues with a 5-minute deduplication window; another
  meaning than `key`, so a driver option when one is needed.
- [3][low] **Reading and moving failed jobs**: listing the failed jobs of a queue, trying them
  again, removing them (BullMQ `retryJobs` / `clean`, pg-boss `retry` / `redrive`).
- [4][low] **Flows**: jobs that wait for other jobs (BullMQ flows, pg-boss `flow`).
- [5][low] **Rate limits and group concurrency**: BullMQ's limiter and groups, pg-boss's group
  concurrency.
- [6][low] **Wake-ups in pg-boss**: LISTEN / NOTIFY through the database, so a worker does not wait
  for its next poll; needs a `listen` of the adapter over a client of `@leyyo/sql-postgres`.
