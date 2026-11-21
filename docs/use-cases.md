# Use cases

The reasons behind features, written down when they were decided, so the examples, the tutorials
and the getting-started guide (Phase 6 of leyyo/common-mono's `todo.md`) can tell the story behind
each API. One section per feature: the situation, what NestJS does, what Leyyo offers, and what it
brings to a team.

## Job queues on PostgreSQL, Redis or SQS behind one API

**Situation.** A service has PostgreSQL but no Redis. To send welcome mails in the background, the
team must add a Redis that keeps its data, run it, back it up and watch it, only for a queue.

**In NestJS.** `@nestjs/bullmq` (and the older `@nestjs/bull`) is the native choice, so a queue
means Redis. pg-boss and SQS have community wrappers or none; a team that moves from one to the
other rewrites its producers and consumers.

**What Leyyo offers.** One base, `QueueBase`, with three drivers: `QueuePgboss` (the default, jobs
in PostgreSQL on a database of `@leyyo/sql-postgres`), `QueueBullmq` (Redis, on the ioredis of
`@leyyo/cache-ioredis`) and `QueueAws` (SQS).

```ts
QueuePgboss.configure(QUEUE_PGBOSS_CONFIG); // QUEUE_PGBOSS_*, or SQL_POSTGRES_*

const id = await queues.get().add('emails.send-welcome', { data: { userId }, delayMs: 60_000 });
```

**What it brings.**

- A service with PostgreSQL gets a job queue with no new server.
- pg-boss shares an attached `SqlPostgres` with the same parameters, and its config falls back to
  `SQL_POSTGRES_*`, so nothing is configured twice.
- On pg-boss a worker wakes as soon as a job is added, by any process (`NOTIFY leyyo_queue`),
  instead of waiting for the next poll.
- Every driver passes the same shared suite (`queueSuite`), so the API means the same everywhere.

**Why it is shaped this way.** pg-boss is the default because most services already have
PostgreSQL. BullMQ needs a Redis that keeps its data (AOF), never the cache Redis, which runs
without a disk and loses everything when it restarts.

## BullMQ's features on pg-boss too

**Situation.** A team picked pg-boss to avoid Redis, then needs a debounce ("reindex a product
once its changes stop for 5 seconds"), a flow ("build the report once its parts are fetched") and
a screen of failed jobs.

**In NestJS.** `@nestjs/bullmq` exposes BullMQ's features well: retries, delays, priorities,
dedup, debounce, rate limit, flows, progress. On pg-boss the team writes them itself on top of the
raw library.

**What Leyyo offers.** The same options on every driver that can do them: `key` with `throttleMs`
or `debounceMs`, `addFlow([...])`, `listFailed` / `retryFailed` / `removeFailed`. pg-boss's debounce
is built on its `upsert` by `singletonKey`.

```ts
// reindexes a product once its changes stop for 5 seconds
await queue.add('products.reindex', { data: { id }, key: `product-${id}`, debounceMs: 5_000 });

const ids = await queue.addFlow([
  { queue: 'reports.build', ref: 'report', data: { id }, dependsOn: ['sales', 'stock'] },
  { queue: 'reports.fetch', ref: 'sales', data: { id, part: 'sales' } },
  { queue: 'reports.fetch', ref: 'stock', data: { id, part: 'stock' } },
]);
```

**What it brings.**

- Choosing PostgreSQL over Redis no longer means giving up features.
- `listFailed` answers `{ items, pagination }` like every Leyyo list, ready for an admin screen.
- An add during a debounced job's run starts a new job, so a change made during a run is never
  lost.

## Concurrency per tenant on pg-boss

**Situation.** One large customer adds ten thousand export jobs at once. With a worker
concurrency of 10, every other customer waits until those are done.

**In NestJS.** BullMQ has groups only in its paid version (BullMQ Pro); `@nestjs/bullmq` on the
open source BullMQ has none. Teams split queues per tenant or write their own fairness.

**What Leyyo offers.** `group` on a job and `groupConcurrency` on a worker: at most that many jobs
of one group run at a time, over every worker. pg-boss does it (`hasGroups`).

```ts
await queue.add('reports.export', { data, group: tenantId });

await queue.process({
  queue: 'reports.export',
  concurrency: 10,
  groupConcurrency: 2, // one tenant takes at most 2 of the 10
  handler: (job) => exportReport(job.data),
});
```

**What it brings.**

- One noisy tenant cannot starve the others, with no paid licence and no queue per tenant.
- `rateLimit: { max, durationMs }` on a worker caps how many jobs start over every worker (BullMQ's
  limiter, `hasRateLimit`), for a third-party API with a quota.

## Capability flags instead of silent no-ops

**Situation.** A team moves from BullMQ to SQS. Its code still sets `priority` and calls
`job.progress`; SQS has neither, and nothing tells the team.

**In NestJS.** There is one queue library at a time, so the question does not come up until the
team switches libraries and rewrites the code.

**What Leyyo offers.** Every driver says what its system can do: `hasPriority`, `hasProgress`,
`hasJobState`, `hasUniqueKey`, `hasKeyWindows`, `hasDebounce`, `hasGroups`, `hasRateLimit`,
`hasFailedJobs`, `hasFlows`. A call that asks for a missing one fails with a developer error
(`leyyo.queue.no-groups`, `leyyo.queue.no-priority`, ...) that says what to leave out.

**What it brings.**

- A switch of driver fails loudly where the code relies on a missing feature, at the call or at the
  worker's start, instead of quietly losing priorities or groups.
- The flags are on the connection, so a shared library can check them before using a feature.

## Job timeout, abort signal and grace

**Situation.** A monthly report job hangs on a slow database. The worker slot stays taken, the
job's lock runs out, and another worker starts the same job next to the stuck one.

**In NestJS.** BullMQ has no timeout per try; a stalled job is detected by its lock, and the hung
promise keeps running. A team adds its own `Promise.race` and hopes the work stops.

**What Leyyo offers.** `jobTimeoutMs` (15 minutes by default) per try. When it passes,
`job.signal` is aborted with `HandlerTimeoutError`, and the driver keeps the job (its lock, its
visibility) for `jobGraceMs` (5 % of the timeout, at least 1 s). A handler that does not end keeps
its slot until it ends, so the pod never runs more jobs than its concurrency.

```ts
await queue.process({
  queue: 'reports.build-monthly',
  handler: async (job) => {
    for (const part of parts) {
      job.signal.throwIfAborted();
      await build(part, { signal: job.signal });
    }
  },
});
```

**What it brings.**

- A hung job is found and logged, and the work it started is told to stop.
- A job never runs twice at once: BullMQ renews its lock, SQS keeps the message hidden, pg-boss
  keeps it active until the handler ended.
- When the lease is lost anyway (fencing), the handler is aborted, so it never runs next to the
  worker that has the job now.

## Correlation and data version on every job

**Situation.** A job fails an hour after the request that added it. The log of the job must carry
the request's correlation id, and the job's payload changed shape since it was added.

**In NestJS.** The correlation id is copied into the job data by hand and read back in every
processor; versions go into the queue name or the payload.

**What Leyyo offers.** Every job runs in an `event` context with the correlation id of the call
that added it, and the `messaging` fields (driver, queue, job id, try). `add` takes a `dataVersion`
that travels as `data-version`; propagated context fields go in the W3C `baggage` header, taken
only when the connection trusts it (`propagation.fromInbound`: the connection's own setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default); `isBaggageTrusted`, `PROPAGATION_TRUSTED_KINDS=event`).

**What it brings.**

- Logs of the request and the job join on one id, with no code in processors.
- A job with an invalid `data-version` fails for good with `QueueJobInvalidError` instead of
  reaching the handler.
- A job that is not JSON is logged with its size, never with the parse error that quotes the
  payload.

## Workers and dispatchers through the handler pipeline

**Situation.** Job handlers need validation and middleware like HTTP handlers, and the code that
adds jobs should not send data the worker will refuse.

**In NestJS.** `@Processor` / `WorkerHost` of `@nestjs/bullmq` runs outside pipes and guards; a
producer is a `Queue` injected with `@InjectQueue`, with no validation of what it adds.

**What Leyyo offers.** `@Worker` / `@OnJob` and `@Dispatcher` / `@Enqueue` run through the handler
pipeline of `@leyyo/core`, with `@Input` on both sides.

```ts
@Dispatcher()
export class MailDispatcher {
  @Enqueue('emails.send-welcome')
  @Input(SendWelcomeDto)
  sendWelcome(data: SendWelcomeDto, options?: DispatchOptions): Promise<string> {
    return enqueued(data, options);
  }
}
```

**What it brings.**

- Data that fails `@Input` is never added; a job that fails it in the worker fails at once,
  without retries.
- In a task of `leyyo run` the dispatchers work but no worker starts.

## Optional queue connections

**Situation.** The reports queue's Redis is down. The service could take orders without it, but
it does not start.

**In NestJS.** A queue that cannot connect at bootstrap fails or hangs the start; making it
optional is code by hand.

**What Leyyo offers.** `.optional()` on the setup: the connection is tried again in the
background, its calls fail at once with `QueueUnavailableError`, and its workers start once it is
back.

```ts
QueueBullmq.create('reports').configure(QUEUE_BULLMQ_CONFIG).optional();
```

**What it brings.**

- The service starts and serves what does not need the queue.
- The health check shows `required: false`, and `usedBy` lists the `@Worker` and `@Dispatcher`
  classes that need it.

## Pausing workers from the hub on every pod

**Situation.** A mail provider has an outage. The mail workers must stop on every pod for a while
and start again, and no job may be lost.

**In NestJS.** BullMQ has `queue.pause()`, which pauses the whole queue in Redis, from code.
There is no command an operator sends to some pods, some queues or one service, and pg-boss and
SQS have nothing alike.

**What Leyyo offers.** With `MESSAGING_COMMANDS=queue` the workers take `queue.pause-reader` and
`queue.resume-reader` from the hub, by service, pod, connection and queue. A paused worker stops
after its running jobs; its jobs wait in the queue.

**What it brings.**

- One command on every driver, from the hub, with no deploy.
- The new state goes up as `queue.endpoint-paused` / `queue.endpoint-resumed` with the command's
  `reason` and `by`.
- A pod that starts while a pause holds starts paused.

## Queue policies and endpoint reports

**Situation.** Several services add jobs to `emails.send-welcome`; only the mail service should
process it, and nobody knows who adds what.

**In NestJS.** There is no record of producers and consumers per queue.

**What Leyyo offers.** A queue may be given by its `MessagingPolicy`, kept by its owner in its
types package. Workers report themselves as readers and producers as writers
(`queue.endpoint-declared`, `queue.endpoint-observed`).

```ts
export const SendWelcome = {
  target: 'emails.send-welcome',
  owner: 'mail-service',
  access: { writers: ['user-service'], readers: ['mail-service'] },
  category: 'mail',
} as const satisfies MessagingPolicy;

@OnJob(SendWelcome)
```

**What it brings.**

- A worker outside the policy fails with `leyyo.core.messaging.not-allowed`; a job added outside
  it is still added, with one warning.
- A live map of who adds and who processes each queue.

## Stop running jobs on shutdown (planned, todo [7])

**Situation.** A pod is told to stop while a long job runs. The drain should tell the job to stop,
not wait out its full timeout.

**What is planned.** Today a stop frees only the slots of jobs that already overran; a handler's
signal is aborted only by its timeout. The plan is to abort the signals of running jobs on
shutdown.

## At parity with NestJS

- Retries with a fixed or doubling wait, delays, priorities and unique keys: `@nestjs/bullmq` has
  them through BullMQ.
- Job state and progress (`findJob`, `job.progress`) on drivers that keep them.
- Prometheus metrics (`queue_jobs_added_total`, `queue_jobs_processed_total`,
  `queue_job_duration_seconds`) and a health check per connection, with no code once
  `@leyyo/app-infra` is imported (Nest: `@willsoto/nestjs-prometheus`, `@nestjs/terminus`).
- Repeated jobs: BullMQ's `repeat` lives in the queue in Nest; in Leyyo they belong to the
  scheduler (leyyo/scheduler-mono), so Nest is ahead for teams that want them in the queue.
- A memory queue (`QueueMemory`) and a shared driver suite for tests.
