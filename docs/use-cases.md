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
- pg-boss shares an attached `SqlPostgres` with the same parameters, also one that opens at
  bootstrap (`SQL_POSTGRES_EAGER`) or names the default `connectionScope: 'process'`, and its
  config falls back to `SQL_POSTGRES_*`, so nothing is configured twice.
- On pg-boss a worker wakes as soon as a job is added, by any process (`NOTIFY leyyo_queue`),
  instead of waiting for the next poll.
- Every driver passes the same shared suite (`queueSuite`), so the API means the same everywhere.

**Why it is shaped this way.** pg-boss is the default because most services already have
PostgreSQL. BullMQ needs a Redis that keeps its data (AOF), never the cache Redis, which runs
without a disk and loses everything when it restarts.

**queue-u13** queue-t99, queue-t102, queue-t157, queue-t161, queue-t132, queue-t136, queue-t30

**queue-e167** queue-t149, queue-t150, queue-t165, queue-t166, queue-t138

**queue-d168** queue-t162, queue-t137, queue-t139, queue-t140, queue-t33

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
  The `reason` of a failed job is the FQN of its error class (`leyyo.queue.QueueTimeoutError`) on
  every driver, the class name of one without, never the message, which may hold the job's data.
- An add during a debounced job's run starts a new job, so a change made during a run is never
  lost.

**queue-u14** queue-t28, queue-t142, queue-t186

**queue-d169** queue-t110, queue-t151, queue-t152, queue-t153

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

**queue-u15**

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

**queue-u16**

**queue-d170** queue-t109, queue-t111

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

**queue-u17** queue-t116, queue-t118, queue-t120, queue-t127

**queue-e171** queue-t119, queue-t124, queue-t144, queue-t146, queue-t39, queue-t44, queue-t163, queue-t164

**queue-d172** queue-t117, queue-t122, queue-t141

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

**queue-u18** queue-t69, queue-t73, queue-t112

**queue-e173** queue-t113, queue-t114, queue-t115, queue-t126

**queue-d174** queue-t125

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

**queue-u19** queue-t69, queue-t73, queue-t77, queue-t67

**queue-e175** queue-t70, queue-t71, queue-t68

**queue-d176** queue-t74, queue-t75, queue-t72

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

**queue-u20** queue-t76

**queue-e177** queue-t78, queue-t133, queue-t135, queue-t158, queue-t160, queue-t36, queue-t37

**queue-e200** queue-t197, queue-t198, queue-t199 — the check also tells whether the workers of the pod still take jobs, and how many jobs wait where the driver counts them cheaply; a dead worker turns the service DEGRADED, a paused one does not

## Pausing workers from the hub on every pod

**Situation.** A mail provider has an outage. The mail workers must stop on every pod for a while
and start again, and no job may be lost.

**In NestJS.** BullMQ has `queue.pause()`, which pauses the whole queue in Redis, from code.
There is no command an operator sends to some pods, some queues or one service, and pg-boss and
SQS have nothing alike.

**What Leyyo offers.** With `HUB_MESSAGING_COMMANDS=queue` the workers take `queue.pause-reader` and
`queue.resume-reader` from the hub, by service, pod, connection and queue. A paused worker stops
after its running jobs, whose signals are not aborted; its jobs wait in the queue.

**What it brings.**

- One command on every driver, from the hub, with no deploy.
- The new state goes up as `queue.endpoint-paused` / `queue.endpoint-resumed` with the command's
  `reason` and `by`.
- A pod that starts while a pause holds starts paused.

**queue-u21** queue-t91

**queue-e178** queue-t92, queue-t93, queue-t94, queue-t95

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

**queue-u22** queue-t89

**queue-d179** queue-t90

## A time limit on every call to the server

**Situation.** The queue's Redis or PostgreSQL stops answering without closing the connection. An
`add` in a request handler waits until the client gives up, and the request with it.

**In NestJS.** BullMQ and pg-boss wait on their client; a time limit per call is a `Promise.race`
a team writes around every call.

**What Leyyo offers.** Every call of a driver (the open, an add, the start of a worker, a ping, the
close) takes at most `callTimeoutMs` (0 turns the limit off). Past it the call fails with
`QueueTimeoutError` (504) and the connection stays up; a worker that starts after its call timed
out is stopped at once, and a close that never ends is given up with one warning.

**What it brings.**

- A silent server costs one call its time limit, not the request that waits on it.
- Startup and shutdown have an upper bound a team can count on.

**queue-u23** queue-t79, queue-t81, queue-t84

**queue-e180** queue-t80, queue-t43

**queue-d181** queue-t82

## Connection fields a change while running cannot touch

**Situation.** The config of a running service changes. A new job timeout should apply to the next
job; a new Redis URL must not swap the connection under the running workers.

**In NestJS.** The queue options are read once when the module is built; any change needs a
restart.

**What Leyyo offers.** Each driver marks its connection fields `@Sealed` (the address, the
credentials, the schema of pg-boss, whether baggage is trusted); a change while running never touches them. The tuning fields (tries, waits,
timeouts) stay open.

**What it brings.**

- Timeouts and tries are tuned without a deploy.
- A wrong value pushed while running cannot cut every pod off its queue.

**queue-u24** queue-t159, queue-t134, queue-t31, queue-t32

## Stop running jobs on shutdown

**Situation.** A pod is told to stop while a long job runs. The drain should tell the job to stop,
not wait out its full timeout.

**In NestJS.** `enableShutdownHooks` closes the BullMQ workers, and `worker.close()` waits for the
running jobs to end; the handler is not told, so a long job holds the shutdown until it ends or the
pod is killed.

**What Leyyo offers.** `processor.stop()` and `close()` abort the `job.signal` of the running jobs
with `QueueWorkerStoppedError` (503) and wait for each at most its `jobGraceMs`. A handler that
ends by then answers as it ended; one still running fails its try, logged as a warning, and the
job is tried again while tries are left. A pause of the hub does not abort the signals.

**What it brings.**

- A drain is as short as the handlers allow, on every driver.
- A stopped job is not lost: its try fails, and the next worker takes it.
- A handler that stops its own worker keeps its signal and completes its job.

**queue-u25** queue-t183

**queue-e182** queue-t121, queue-t184, queue-t185

## The longest delay of a driver

**Situation.** A service adds a reminder with `delayMs` of three days. On pg-boss it works; moved
to SQS, the same call fails deep in the driver, or worse, a queue would shorten the wait.

**In NestJS.** `@nestjs/bullmq` passes `delay` to BullMQ, which keeps any delay; nothing says how
long another queue keeps one, and a team finds out when SQS refuses `DelaySeconds` above 900.

**What Leyyo offers.** Every driver says its longest delay, `queue.maxDelayMs` (SQS 900000,
`undefined` on BullMQ and pg-boss), and the base refuses a longer `delayMs` or `debounceMs` when
the job is added, with `leyyo.queue.delay-too-long`; its fix points to `@leyyo/delayed`
(leyyo/delayed-mono) for long waits, times of day and jobs tied to records. The queue never
shortens a wait and has no `runAt`.

**What it brings.**

- The same call fails the same way on every driver, before the server is asked.
- A queue stays the tool for short waits (a backoff, a debounce, a few minutes); a long wait goes
  where it survives and can be moved or cancelled by its record.

**queue-u212** queue-t202, queue-t205, queue-t211

**queue-d217** queue-t202, queue-t211 — a delay is never shortened to the driver's limit; a job that
should wait a day and runs after 15 minutes is a bug no test sees

## A job that is worth nothing after a time

**Situation.** A service adds a job that sends a one-time code valid for five minutes. The workers
are busy, or the queue was down for an hour; when the job is taken at last, the code has expired,
and the SMS only confuses the user (and costs money).

**In NestJS.** `@nestjs/bullmq` has no deadline of a job: the handler compares a time it put into
the data itself, in every handler, and the job counts as completed. A request's timeout does not
reach the job either.

**What Leyyo offers.** `deadline` of `add` (a `Date` or epoch milliseconds), given per job. The
base writes it into the job's `Deadline` header (`callDeadline.toMessage` of `@leyyo/core`) and
reads it when a worker takes the job, on every driver and for a pushed job too: a job taken after
it is not run and fails for good with `QueueJobExpiredError`, whatever tries are left, logged and
counted in `queue_jobs_expired_total`. A job taken in time runs with the time left as the deadline
of its call, so its outgoing calls send it on (`Request-Timeout`).

```ts
await queues.get().add('sms.send-code', { data: { phone, code }, deadline: Date.now() + 300_000 });
```

**What it brings.**

- No handler compares times by hand, and a late try after a failed one is not run either.
- An expired job is `failed`, with its reason in `listFailed`: it shows up where the team already
  looks, instead of counting as done.
- The deadline is the job's own: a job added by a request with a timeout of two seconds still runs
  a minute later, unless the job itself was given a deadline.

**queue-u331** queue-t325, queue-t326, queue-t327, queue-t328

**queue-d332** queue-t326, queue-t328 — an expired job fails for good instead of being dropped as
done: a job that never ran must not look like one that did

**queue-e333** queue-t327, queue-t329, queue-t330 — the deadline is a time, never the time left of the call
that adds the job (which would grow by the wait, and end the job with its request); a platform's
delivery hands the header over in lower case and gets no deadline in its own context; through the
outbox a `Date` would turn into text, so it is kept as epoch milliseconds

## Cancel a job before it runs

**Situation.** A user cancels an order; the "remind to pay" job, delayed by an hour, must not run.

**In NestJS.** `job.remove()` of BullMQ removes a job, but also a completed or failed one, and
throws on an active one; on another queue the code is different again.

**What Leyyo offers.** `queue.cancel(queue, id)` behind `hasCancel` (BullMQ, pg-boss, the memory
queue; SQS and QStash refuse it with `leyyo.queue.no-cancel`). It removes a job that waits, is
delayed or waits for its next try, and answers `true`; a job that runs finishes, and one that
ended, an unknown id or a job of a flow answers `false`. A cancelled job frees its unique key.

```ts
const id = await queues
  .get()
  .add('orders.remind-payment', { data: { orderId }, delayMs: 3_600_000 });
// later, when the order is cancelled
await queues.get().cancel('orders.remind-payment', id);
```

**What it brings.**

- One meaning on every driver that can cancel: never a running job stopped halfway, never a
  finished job's record deleted.
- The handler need not read the order again only to skip a job that is no longer wanted.

**queue-u213** queue-t203, queue-t204, queue-t206

**queue-e215** queue-t203, queue-t204 — a job taken between the read of its state and the remove
still runs (BullMQ refuses a locked job; pg-boss deletes only a job that has not started, in one
statement); a job of a flow is left, as the job waiting for it would wait forever

## Jobs pushed by a platform

**Situation.** A service runs where no process can poll a queue: an edge queue consumer, a
function a queue triggers, a hosted queue that calls a webhook. The platform hands over a batch
and wants to know, for each message, whether to acknowledge it, retry it or give it up.

**In NestJS.** The BullMQ worker polls Redis; a pushed batch has no entry point, so a team writes
its own handler, without the input checks, the context, the timeouts and the metrics of its
workers.

**What Leyyo offers.** A worker of `mode: 'push'` starts no worker of the driver; the platform's
messages go to `workers.deliver(queue, WireReceived[])`, which runs each through the same
`@OnJob` method as a pulled job and answers a `JobOutcome` per job, in order: `isOk`, a failed try
(the platform retries) or `isFinal` (a validation error, a bad data version: no retry).
`WireReceived` and `JobOutcome` are stable public contracts. `workers.useMode('push')` makes
`QueueHost` mount the workers that way.

```ts
workers.useMode('push');
export default {
  async queue(batch) {
    const outcomes = await workers.deliver('emails.send-welcome', batch.messages.map(toWire));
    batch.messages.forEach((m, i) => (outcomes[i]?.isOk ? m.ack() : m.retry()));
  },
};
```

**What it brings.**

- The same handlers run pulled and pushed jobs; moving a service to an edge runtime changes its
  entry point, not its workers.
- `concurrency` holds in the process; a timed-out try is answered once its handler ended, so the
  platform never hands the job to another worker while it still runs.

**queue-u214** queue-t207, queue-t208, queue-t210

**queue-e216** queue-t209, queue-t210 — a stopped, paused or closed worker, and the pool after a
shutdown, answer every job as a failed try with `QueueWorkerStoppedError`, so the platform delivers
it again

**queue-d218** queue-t209 — a pushed worker takes no `groupConcurrency` or `rateLimit` (the platform
sets those), and a pulling worker refuses `deliver` (`leyyo.queue.not-push`): a job pushed to it
as well could run twice

## A queue connection opens when it is first used

**Situation.** An API service adds a report job now and then; the jobs run elsewhere. Opening the
queue's connection at every start costs a Redis or PostgreSQL connection per pod, and a queue server
that is down at that moment holds the start of a service that may not add a job for hours.

**In NestJS.** `BullModule.registerQueue` (`@nestjs/bullmq`) makes the BullMQ queue when the module
starts, and its ioredis connection connects then; opening it later is code by hand.

**What Leyyo offers.** A connection opens at bootstrap only when a pulling worker takes jobs from
it or it is eager; any other opens on its first add, concurrent first adds sharing one open. The
config is still read and checked at bootstrap.

```ts
QueuePgboss.configure(QUEUE_PGBOSS_CONFIG); // no worker in this service: opens on its first add
QueuePgboss.create('reports')
  .configure({ ...options, eager: true })
  .attach(); // at bootstrap
```

**What it brings.**

- No connection to the queue server from a pod that never adds a job.
- A wrong key still stops the start; only what the server alone can refuse (a password) shows on
  the first add.
- Until it opens, the health check is `UP` with `{ connection: 'idle' }`.
- `QUEUE_EAGER=true` opens every connection at bootstrap without a code change, for a service that
  wants its queue checked at start; `QUEUE_EAGER=false` turns the `eager` of the setups off.
- A task of `leyyo run` starts no worker, so it opens a connection only when it adds a job.
- The memory queue of the tests (`QueueMemory`) opens at bootstrap, as it loads nothing: a test
  finds it open right after the start. `eager: false` or `QUEUE_EAGER=false` leaves it for its
  first use, to test the lazy path.
- `connectionScope` (`process`, `request`) is in the options already, so a driver that opens a
  client per request on an edge runtime comes later without changing the API; the open on the first
  add stays as it is. A connection of the `request` scope never opens at start (also the memory
  queue, which opens at start by default), a pulling worker on one stops the start, and a direct
  `process` in pull mode on one throws; a pushed worker is allowed.
- A connection attached inside a bootstrap hook (2026-12-23, record-39): a service that reads the
  address of a tenant's queue server from its own store attaches it in a bootstrap hook, after
  `QueueHost` ran. In NestJS a queue registered after the module's `onApplicationBootstrap` is
  connected, and its processors started, by hand. Here the host takes it in as it is attached: it
  is known to `connections` and has its health check at once, its config is read, the `@Worker`
  and `@Dispatcher` classes that name it are prepared and declared as for a connection attached in
  time (its pulling workers open it at start and start at serve), and an eager one opens once. A
  wrong config, a failing open or a refused declaration stops the start with its own error
  (`QueueHost.connectLate`, at `ready` and `verify`); the shutdown stops its workers and closes
  it. `@OnBootstrap({ before: [QueueHost] })` is not needed (it works too). A connection attached
  while the application runs joins the same way, with a failure logged as an error
  (`A queue connection attached after the start failed`); it has no `@Worker` class, since a
  worker or a dispatcher whose connection is still not attached at `verify` stops the start
  (`leyyo.queue.not-found`), as before.

**Why it is shaped this way.** Whether a connection is needed at start follows from what is
mounted on it: a pulling worker must take jobs from the first second, a dispatcher only needs the
connection when it adds. A pushed worker takes nothing from its connection, so it opens nothing. A
worker on a driver that only adds jobs is a mistake of the setup, so it stops the start
(`leyyo.core.connections.inbound-on-outbound`).

**queue-u225** test-t150, test-t158, test-t151, queue-t220, queue-t221, queue-t77, queue-t228, queue-t230, queue-t231, queue-t232, queue-t334, queue-t335, queue-t336, queue-t337, queue-t338, queue-t339, queue-t340, queue-t341, queue-t342, queue-t343

**queue-d250** queue-t247 — `connectionScope: 'request'` on a driver that runs `process` only:
refused at attach, or at start when the options come from a config, never ignored.

**queue-e251** queue-t248 — A driver that lists `request` in its `connectionScopes` runs per
request, and a connection of that scope still opens on its first add.

**queue-d252** queue-t248 — `eager` with `connectionScope: 'request'`: refused
(`leyyo.queue.eager-request`), the option at attach, its driver's key at start, or
`QUEUE_EAGER=true` at start; never ignored.

**queue-d253** queue-t248 — A pulling worker on a connection of the request scope: the start fails
(`leyyo.queue.request-inbound`), also for a worker that is held back or lazy.

**queue-d254** queue-t248 — A direct `process` in pull mode on a connection of the request scope:
refused (`leyyo.queue.request-inbound`); a worker in push mode is allowed.

**queue-e255** queue-t248 — A driver that opens at start by default (the memory driver) never opens
at start under the request scope.

## Web pods and worker pods from one image

**Situation.** One image runs as web pods that serve HTTP and add jobs, and as worker pods that run
them. The web pods must not run jobs: their CPU and memory are sized for HTTP, and a long report
would slow the answers.

**In NestJS.** The application leaves the `@Processor` classes out of the web pods' module, or
reads a variable of its own to skip them; there is no per-connection switch.

**What Leyyo offers.** `listeners: false` on a connection, or `QUEUE_LISTENERS=off` for every
connection of the pod, holds the workers back: they are compiled at bootstrap, logged once, listed
by `workers.held()` and in the health check, and start on `workers.start()`.

```ts
// worker pods leave QUEUE_LISTENERS unset; web pods set QUEUE_LISTENERS=off
await workers.start('reports'); // later, from a command or a hub message
```

**What it brings.**

- The same code and image for both roles; the deployment sets one variable.
- A held worker does not open its connection; a web pod opens it on its first add only.
- The health check shows `held: ['ReportWorker']`, so an operator sees what waits, and it never
  makes the check `DOWN`.

**queue-u226** test-t163, test-t164

## The queue library loads only when a connection opens

**Situation.** A service imports `@leyyo/queue-aws` for jobs that run in some deployments only.
Loading the AWS SDK, BullMQ or pg-boss in every process costs memory and start time for nothing.

**In NestJS.** `@nestjs/bullmq` imports BullMQ with the module, whether or not a queue is used.

**What Leyyo offers.** The drivers load their library when the connection opens, not when the
package is imported. The libraries are re-exported only from the `/sdk` entries
(`import { bullmq } from '@leyyo/queue-bullmq/sdk'`, `import { pgboss } from '@leyyo/queue-pgboss/sdk'`,
`import { sqs } from '@leyyo/queue-aws/sdk'`), so importing a driver loads none.

**What it brings.**

- A process whose connection never opens never loads the library.
- Code that needs the library's types or classes imports them from `/sdk` and loads it knowingly.

**queue-u227** queue-t223, queue-t224, queue-t229

## A rarely used worker loaded on its first job

**Situation.** A service runs a dozen queues. One of them, a monthly report export, is run by a
heavy class that pulls in a spreadsheet library and a large template set. Every pod imports that
class at start and keeps it in memory, although the job comes a few times a month, and a cold
start pays its import every time.

**In NestJS.** A BullMQ processor (`@Processor` of `@nestjs/bullmq`) is a provider found by the
module graph at start, so its class and its imports load with the module. `LazyModuleLoader` loads
a module on demand, but only from code that calls it; the team either keeps the processor eager or
writes a thin one that loads the heavy module by hand and fails the job itself when that load
fails.

**What Leyyo offers.** `workers.lazy('velo.reports.ReportWorker', { queues:
['reports.build-report'] })` declares the worker by the FQN of its class, an entry of a unit. Its
queues start at bootstrap, pulled or pushed, so jobs are taken from the start; the class is
imported only when the first job comes, once, shared by the jobs that arrive together. An FQN that
no unit lists stops the start. A load that fails is a failed try of that job: a pulled job is
tried again and then stays `failed`, a pushed one is answered as a failed try so the platform
delivers it again, and the worker keeps running. The class declares nothing but `@Worker()` and
its `@OnJob` methods, and a class whose queues differ from the declared ones fails its jobs with
the queues named.

```ts
export const reportsUnit = defineUnit('velo.reports.ReportsUnit', {
  entries: { 'velo.reports.ReportWorker': () => import('./report.worker.ts') },
});

workers.lazy('velo.reports.ReportWorker', { queues: ['reports.build-report'], concurrency: 2 });
```

**What it brings.**

- A pod that never gets the job never loads the class; the cold start skips its import.
- A typo in the FQN fails the start, not the first job weeks later.
- A broken module costs the tries of a job, never the worker; the job is kept as `failed`.

**queue-u239** queue-t234, queue-t235, queue-t236

## A lazy worker declared on its class

**Situation.** The heavy report worker of a service should load on its first job, but its team
keeps the queues and their concurrency where they read them every day: on `@Worker` and `@OnJob`
of the class. Declaring them a second time with `workers.lazy` in a unit file means two places to
keep in step, and one `concurrency` for all the queues of the class.

**In NestJS.** A BullMQ processor (`@Processor` of `@nestjs/bullmq`) cannot be declared without
its class; `LazyModuleLoader` loads a module only from code that calls it.

**What Leyyo offers.** `@Lazy()` on a `@Worker` class. `leyyo extract` reads the class and writes its
record (the options of `@Worker`, and each `@OnJob` method with its queue and options) into
`src/leyyo/gen/lazy.ts`, which `main.ts` imports first. At start the queues start from the record,
each with the concurrency of its `@OnJob`, without importing the file; the class loads on its
first job and is compared with its record. A stale record (the class changed after `leyyo extract`) is
the developer warning `leyyo.core.lazy.stale.record`, and a job of a recorded queue the class no
longer runs fails its try and stays `failed`, instead of being done unrun. With `LEYYO_LAZY=off`,
or a class imported early, the worker is mounted eagerly from its class. A class declared by both
a record and `workers.lazy`, or a record without a queue, stops the start.

```ts
@Fqn('velo.reports.ReportWorker')
@Lazy()
@Worker({ connection: 'reports' })
export class ReportWorker {
  @OnJob('reports.build-report', { concurrency: 2 })
  async build(data: BuildReportDto): Promise<void> { ... }

  @OnJob('reports.send-report')
  async send(data: SendReportDto): Promise<void> { ... }
}
```

**What it brings.**

- One declaration, on the class, for an eager and a lazy worker alike, with a concurrency per
  queue.
- The start still imports nothing of the class; its queues are taken from the start.
- A forgotten `leyyo extract` shows as a warning and failed jobs that can be retried, never as jobs
  lost.
- Tests load every lazy class at start with one variable.

**queue-u244** queue-t240, queue-t241

## A job's span continues the trace that added it

**Situation.** A request adds a job that sends a receipt; the job fails a minute later on another
pod. In the tracing backend the job should sit in the request's trace, with the worker's span under
it, and the failure line of the job should carry the same trace id.

**In NestJS.** Nest has no tracing of its own. The OpenTelemetry instrumentations patch a client
library (one package per library), and a BullMQ, pg-boss or SQS job carries the trace only when the
team writes the trace context into the job and reads it back in every processor.

**What Leyyo offers.** With `@leyyo/app-otel` imported, `add` writes `traceparent` from the active
span, and every try of a job runs in a span `process <queue>` that continues that trace. The worker
method's span is its child, and the lines written after the handler (its failure) carry the trace
ids. The span ends with the attributes of the job's context: `messaging.system`,
`messaging.destination.name` (the queue) and `messaging.message.id` (the job id). It sits in the
base, so every driver has it.

**What it brings.**

- One trace from the request to the job, on BullMQ, pg-boss, SQS or QStash, with no code in
  workers.
- The failure line of a job leads to its trace.
- Without a tracer nothing is started.

**queue-u242** queue-t237

## BullMQ on a Redis Cluster without a migration

**Situation.** A service's jobs outgrow one Redis server, and the team moves BullMQ to a Redis
Cluster. The queues must keep working with no data moved by hand, and delayed jobs must still run
when they are due.

**In NestJS.** `@nestjs/bullmq` passes the connection to BullMQ; the team sets the queue prefix
with a hash tag itself so the keys of a queue share a slot, and tunes the timeouts of the workers'
blocking connections by hand.

**What Leyyo offers.** The driver hash-tags every queue name (`{orders.send}`), so the keys of a
queue are in one slot and the queues spread over the shards; a queue name with braces is refused.
On a cluster the queue shares a `CacheIoredis` set up with `.cluster()`, and a worker's own
connection, a copy of that cluster, never inherits its command or socket timeout, so a blocking
read waits up to the next delayed job instead of failing after `commandTimeoutMs`.

**What it brings.**

- A move to a cluster needs no change in code and no migration of keys.
- A delayed job runs when it is due on a cluster as on one server.
- A short command timeout for the shared connection never cuts the workers' waits.

**queue-u243** queue-t140, queue-t238

## A job in an isolated worker adds jobs on the main thread's connection

**Situation.** A nightly job runs in an isolated worker of `@leyyo/core` so that its heavy imports
are freed after each run. At its end it must add a job that mails the report. A connection of its
own in the worker would start on every run and add one more client to the server per worker alive.

**In NestJS.** A `worker_threads` worker has none of the application's providers: the team creates a
client in the worker, or posts its own messages to the main thread and carries the correlation id
and the trace by hand.

**What Leyyo offers.** In an isolated worker the `@Enqueue` methods, `add`, `addMany` and `addFlow`
go to the main thread through `isolated.relay` of `@leyyo/core`, which adds the jobs on its open
connection of the same name, in the context of the worker's call: the job carries the worker's
correlation id and propagated fields, and the headers, metrics and policies are the main thread's.
The worker gets the job ids; an error of the main thread (a reserved header) fails the worker's call
as its own class. Nothing opens or subscribes in the worker.

The calls on jobs go the same way (common-1683): `listFailed`, `retryFailed`, `removeFailed`,
`findJob` and `cancel` in the worker are made on the main thread's connection of the same name,
which checks them there and answers the page, the `JobInfo`, whether the job was cancelled, or its
error as its class. A worker that looks up a job it added, or a nightly job that retries the failed
ones of a queue, needs no connection of its own either. `queues.get('mails')` in the worker answers
a stub of the main thread's connection that opens nothing and relays these calls.

**What it brings.**

- A class moves into a worker without changing how it adds.
- One connection per pod, whatever runs in its workers.
- About 20 to 45 µs a call (`bench/relay.bench.ts` of the base), against the tens of milliseconds a worker costs anyway.

**queue-u246** queue-t245, queue-t261, queue-t262, queue-t263, queue-t264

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

**queue-u26** queue-t106, queue-t107, queue-t108, queue-t96
