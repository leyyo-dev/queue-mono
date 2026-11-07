# Later phases

- **Unique keys in time windows**: one job per key for a while (BullMQ throttle with `ttl`,
  debounce with `extend` / `replace`; pg-boss `singletonSeconds`, `sendDebounced`). Their windows
  are counted differently (from the first add in BullMQ, in clock slots in pg-boss), so they stay
  each driver's own until a use needs one meaning.
- **SQS FIFO queues**: ordered queues with a 5-minute deduplication window; another meaning than
  `key`, so a driver option when one is needed.
- **Repeating jobs**: not here. Cron and every-n jobs belong to leyyo/scheduler-mono; a job that
  must run in a queue on a schedule is added by a scheduler job (a queue plug of scheduler-mono,
  when one is needed).
- **Reading and moving failed jobs**: listing the failed jobs of a queue, trying them again,
  removing them (BullMQ `retryJobs` / `clean`, pg-boss `retry` / `redrive`).
- **Flows**: jobs that wait for other jobs (BullMQ flows, pg-boss `flow`).
- **Rate limits and group concurrency**: BullMQ's limiter and groups, pg-boss's group concurrency.
- **Wake-ups in pg-boss**: LISTEN / NOTIFY through the database, so a worker does not wait for its
  next poll; needs a `listen` of the adapter over a client of `@leyyo/sql-postgres`.
- **Metrics**: `queue_jobs_total{queue, status}`, `queue_job_duration_seconds{queue}` and the like,
  with the infra / OpenTelemetry phase.
- **More drivers**: none planned after SQS. Bee-Queue adds nothing BullMQ lacks; Agenda needs
  MongoDB, which the platform does not run.
