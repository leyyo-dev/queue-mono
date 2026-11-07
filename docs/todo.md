# Later phases

- **Unique jobs**: a key that keeps a job from being added twice (BullMQ `jobId`, pg-boss
  `singletonKey`); their meanings differ, so the shape waits for a use.
- **Repeating jobs**: cron and every-n jobs of BullMQ's job schedulers and pg-boss's `schedule`;
  first decide where they meet leyyo/scheduler-mono, which already runs timed jobs.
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
