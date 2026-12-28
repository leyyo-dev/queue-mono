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
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 queue
🟩 jobs
🟩 stable

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

# @leyyo/queue

The job queue base of the Leyyo platform for Node.js: named queue connections, jobs taken by one
worker with retries, delays and priorities, workers and dispatchers, a memory queue and the shared
driver tests. A driver package connects it to a queue system (`@leyyo/queue-bullmq`,
`@leyyo/queue-pgboss`).

```bash
npm install @leyyo/core @leyyo/queue @leyyo/queue-bullmq
```

## Connections

```ts
QueueBullmq.configure(QUEUE_BULLMQ_CONFIG); // QUEUE_BULLMQ_*, read and checked at bootstrap
QueueBullmq.create('mails')
  .configure({ url, retries: 5, retryDelayMs: 2000, isBackoff: true })
  .attach();
queues.get(); // the `main` connection
```

- Every driver is `Queue{Driver}` (`QueueBullmq`, `QueuePgboss`, `QueueAws`) and extends
  `QueueBase`; its setup takes one `.configure(...)` (the options, or the config's token, class or
  an arrow returning it), an optional `.native(...)` with the library's own options, and
  `.attach()`. The name is `main` without one; another name reads `QUEUE_{DRIVER}_{NAME}_*`.
- A config reference the driver cannot read is a developer error with core's keys, the same in every
  area: `leyyo.core.config.no-config` when the setup is built (`.attach()`, or the start for a setup
  that is not attached) and the driver has no config, so it takes options only, or its config is not
  a `@Config` class (for a name other than `main`); `leyyo.core.config.wrong-config` when the
  options are read at start and the reference names another driver's config. Both carry `area`
  (`queue`) and `name` (the connection) in their params; `wrong-config` adds `expected` and
  `actual`, the two config classes.
- `retries` (3), `retryDelayMs` (1000) and `isBackoff` (the wait doubles before each further try)
  are options of every driver (`QUEUE_{DRIVER}_RETRIES`, ...). A job may give its own.
- `jobTimeoutMs` (900000, 15 minutes; 1000 to 86400000, `QUEUE_{DRIVER}_JOB_TIMEOUT_MS`) is how
  long one try may run. When it passes, the try's `job.signal` is aborted with
  `HandlerTimeoutError` of `@leyyo/core`, and the worker keeps the job (its lock, its visibility)
  up to `jobGraceMs` (5 % of the timeout, at least 1000; 0 to 3600000,
  `QUEUE_{DRIVER}_JOB_GRACE_MS`) for the handler to end. Then the try fails and the job is tried
  again like any failure. A handler that has not ended by then is logged as an error (`a
timed-out job did not end within its grace`) and keeps its slot of the worker's `concurrency`
  until it ends or the worker stops, so the pod never runs more jobs than its concurrency (queue-t119). Every
  driver keeps such a job until the handler ended, and fails it then, so it never runs twice at
  once: BullMQ renews its lock, SQS keeps the message hidden, pg-boss keeps it active (up to its
  expiry, a minute after the grace; a try that outlives it is taken as lost and may run again; queue-t39, queue-t164). A promise cannot be cancelled: **a handler must honour
  its signal** (pass it to `fetch` and to the drivers it calls, check `signal.aborted` between
  steps), and must still be idempotent.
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
- **Outgoing calls of a job.** A call made in a handler that is given no signal (an `HttpClient` of
  `@leyyo/http`, whatever reads `callSignal` of `@leyyo/core`) is cut when the time of the job is up
  (`HandlerTimeoutError`) or its lease is lost (`QueueUnavailableError`, or the driver's own error);
  the `ctx.signal` of an `@OnJob` method aborts with it. It is **not** cut when the worker stops: a
  deploy never cuts a payment in flight. After a stop only `job.signal` is aborted; a call still
  running after `jobGraceMs` goes on until it answers, the job's time is up, its lease is lost or
  the process ends, while the job is tried again as below, so the call must be idempotent. A handler
  that wants its calls cut at a stop too passes `job.signal` on itself. Nothing reaches the signal
  once the handler ended. In the worker thread of an isolated worker the same holds: the job's
  time and a lost lease cut its calls and end the thread about a second later, a stop only tells it
  (queue-t375 to queue-t382).
  **Behaviour change (2026-12-25):** before, a call without a signal ran on after the timeout of its
  job and after its lease was lost, next to the try of another worker.
- A stop of a worker (`processor.stop()`) or of its connection (`close()`) takes no more jobs and
  aborts the `job.signal` of its running jobs with `QueueWorkerStoppedError` (503), so a shutdown
  does not wait out their timeout. It waits for each handler at most its `jobGraceMs`: one that
  ended by then answers as it ended (a job it completed stays completed); one still running fails
  its try, logged as a warning (`a job was stopped with its worker`), and the job is tried again
  while tries are left. The driver no longer holds such a job, so a handler that ignores its
  signal may run next to the next try. A pause from the hub (see "Pausing workers") does not
  abort the signals.
- A handler may stop its own worker (`processor.stop()`) or close its own connection: the call
  does not wait for that worker to stop, which would wait for the handler itself, and leaves that
  handler's signal alone (the other running handlers are told); the worker stops once the handler
  ends.
- `callTimeoutMs` (120000; 0 to 3600000, `QUEUE_{DRIVER}_CALL_TIMEOUT_MS`, `0` turns it off) is
  the longest one call of the connection may take: connecting, adding jobs or a flow, reading a
  job, starting a worker, the calls on failed jobs, a progress, the health check. It only ends a
  call that would wait forever; the library's own timeouts still apply within it. A call past it
  fails with `QueueTimeoutError` (504) and leaves the connection up; a worker that starts after its
  call timed out is stopped.
- `connect(signal?)` takes an abort signal, and `QueueHost` hands over the one of the shared opening:
  an abort fails the open at once with `QueueUnavailableError`, ends the open of the driver, and the
  next one opens anew instead of waiting for it (queue-t361, queue-t362). An open past
  `callTimeoutMs` is ended the same way (queue-t366).

  **Behaviour change (2026-12-25):** before, an open that hung was waited for until `callTimeoutMs`, whatever
  the start's own limit was, and every call after it joined that open and waited too, until the
  process started anew.

- `maxQueues` (1000; `QUEUE_{DRIVER}_MAX_QUEUES`) bounds what a connection keeps per queue: the
  producer markers, the BullMQ queues, the SQS URLs, the pg-boss queues it created. Past it the
  least recently used is dropped (a BullMQ queue is closed), with a warning the first time, and
  made again on its next use.
- `eventWindowMs` (86400000, 24 hours; `QUEUE_{DRIVER}_EVENT_WINDOW_MS`, 0 to 2592000000, `0`
  turns it off) is how long a worker remembers the `event-id` of a job it finished and drops a
  second job of that event (see "Second copies of a relayed job").
- `add` refuses a `dataVersion` that is not a positive integer (`leyyo.queue.invalid-data-version`).
  A received job without `data-version` is version 1; one whose `data-version` is not a positive
  integer fails for good with `QueueJobInvalidError`, logged, and never reaches the handler (queue-t126, queue-t249).
- Delivery is at least once on every driver: a job whose worker died (or stalled, or ran past
  the system's own limit) is run again, so a handler must be safe to run twice. pg-boss takes a
  running job as lost a minute after `jobTimeoutMs` and `jobGraceMs` (or sooner with `heartbeatSeconds`), BullMQ
  when its lock ran out (`lockDurationMs`, `maxStalledCount`), SQS when the message shows again.
- The context fields marked `propagate` travel in the W3C `baggage` header, which the connection
  always writes when it adds a job (queue-t113). A worker takes them only when the connection trusts it:
  `isBaggageTrusted: true` (`QUEUE_{DRIVER}_IS_BAGGAGE_TRUSTED`). The connection's own setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default); workers run in the `queue` kind, apart from a broker's `event`
  (`PROPAGATION_TRUSTED_KINDS=queue`). Whoever can add a job could set them otherwise, so only a
  queue inside the platform, where every producer is a service of it, turns it on.
- A job that is not JSON fails at once and is logged with its queue, id, the error's name and its
  size; never with the parse error's own text, which quotes the payload (queue-t114).
- BullMQ and pg-boss run on a connection of `@leyyo/cache-ioredis` and `@leyyo/sql-postgres`
  (`dsr.5`): their configs fall back to `CACHE_IOREDIS_*` and `SQL_POSTGRES_*` (secrets excepted),
  and an attached connection with the same parameters is shared instead of opening another. Naming
  `connectionScope: 'process'` (the default) on one side only is no other parameter, so that
  connection is still shared.
- `QueueHost` reads the config of every connection at bootstrap, opens the connections a worker
  takes jobs from and the eager ones there (see "When a connection opens"), starts the workers
  once every check of the start passed (`@OnServe`, so a start that fails never takes a job),
  and stops them before it closes the connections at shutdown. Any other connection opens on its
  first add. A setup left without `.attach()` is attached at the start. In a task of `leyyo run`
  (`tasks.isTask` of `@leyyo/core`) the dispatchers are declared but no worker starts, so a
  connection opens on the task's first add (an eager one at bootstrap).

## When a connection opens

A connection opens at bootstrap only when it is needed there: a worker takes jobs from it (a
`@Worker` or a lazy worker in `pull` mode), or it is eager. Any other connection (one that only adds jobs, or whose
workers are pushed) opens on its first add, or its first other call; concurrent first calls share
one open. Its driver loads its library (BullMQ, pg-boss, the SQS client) only then, so a process
that never adds a job never loads it (queue-t219, queue-t224). Its config is still read and checked at bootstrap; a wrong
secret, which only the server can refuse, shows on the first add.

```ts
QueuePgboss.create('reports')
  .configure({ ...options, eager: true })
  .attach(); // opens at bootstrap
QueuePgboss.create('mails')
  .configure({ ...options, listeners: false })
  .attach(); // workers wait
```

| Option      | Driver key                 | Area key (wins)   | Default                                                          |
| ----------- | -------------------------- | ----------------- | ---------------------------------------------------------------- |
| `eager`     | `QUEUE_{DRIVER}_EAGER`     | `QUEUE_EAGER`     | off: opens at bootstrap only with a worker; on for `QueueMemory` |
| `listeners` | `QUEUE_{DRIVER}_LISTENERS` | `QUEUE_LISTENERS` | on: workers start once the start's checks passed                 |

The area keys are `QueueConfig` (FQN `QUEUE_CONFIG`), read for every connection of the process;
set, they win over the driver's key and `.configure(...)`. `QUEUE_EAGER=true` opens every
connection at bootstrap; `QUEUE_LISTENERS=off` holds the workers of every connection back.

- Held-back workers (listeners off) are compiled at bootstrap but not started, and do not open
  their connection. They are logged once at `info` (`workers held back until workers.start(...)`,
  with the connection and the classes). `workers.held()` lists them (`held('jobs')` for one
  connection); `workers.start()` starts them (`start('jobs')` for one connection), opening the
  connection when it is not open yet. One image thus runs web pods that only add jobs
  (`QUEUE_LISTENERS=off`) and worker pods that run them, or starts its workers later from a
  command or a hub message.
- `QueueHost` calls `workers.prepare()` before any connection opens: it compiles the workers and
  marks each class of a pulling worker an inbound user of its connection, so that connection opens
  at bootstrap; `mount()` then starts them. A pushed worker (`workers.useMode('push')`) takes
  nothing from its connection: it opens nothing and is never held back (queue-t270). Neither runs in a task of
  `leyyo run`.
- A connection attached after `QueueHost` ran its bootstrap hook (inside a bootstrap hook of the
  application that runs after it, a ready hook, or while the application runs) joins the lifecycle
  as it is attached (queue-t334 … queue-t343): it is known to `connections` and gets its health
  check `queue-<name>` at once, so its first add opens it; its config is read, the `@Worker` and
  `@Dispatcher` classes that name it are prepared and declared as for one attached in time (a
  pulling worker opens it at start and starts at serve, held back when its workers are off), and
  an eager one opens, once. During the start `QueueHost.connectLate` (a hook of `ready` and of
  `verify`) waits for all of it: a wrong config, an open that fails or a declaration that is
  refused stops the start with its own error. After the start a failure is logged as an error
  (`A queue connection attached after the start failed`) and the next call on the connection
  fails with it. The shutdown stops its workers and closes it; one attached after the shutdown is
  not opened. `@OnBootstrap({ before: [QueueHost] })` is not needed (it works too). The module of
  `@leyyo/queue` (or a driver) must be imported before the start, so that `QueueHost` is part of
  the application.
  - A worker or a dispatcher whose connection is still not attached when the ready hooks are over
    stops the start with `leyyo.queue.not-found`, as it always did; the error now comes from
    `connectLate` at `verify` (or from `workers.mount`) instead of the bootstrap hook.
  - So a connection attached while the application runs has no `@Worker` or `@Dispatcher` class of
    its own: use `process` and `add` on it. A lazy worker is still declared before the start
    (`leyyo.queue.lazy-after-start`).
  - In an isolated worker nothing joins: the worker opens no connection.
  - Code that starts `QueueHost` by hand, outside a lifecycle, calls `connect()`, `connectLate()`
    and `serve()` in this order.
- A driver says what it does with its server (`static direction` of `QueueBase`, read through
  `direction`): `mixed` for the drivers (they add jobs and run them). A pulling worker on a
  connection whose driver is `outbound` (only adds jobs) stops the start with
  `leyyo.core.connections.inbound-on-outbound`, also when it is held back.
- `QueueMemory` opens at bootstrap by default: it loads no library and opens nothing real, so a
  test finds it open right after the start, its `native` (the kept jobs) at hand.
  `.configure({ eager: false })` leaves it for its first use, and `QUEUE_EAGER=false` still wins
  over both.
- `native` throws `leyyo.queue.not-open` while the connection is not open, on every driver and
  `QueueMemory` alike: before its first open (for the memory connection only with `eager: false`
  or `QUEUE_EAGER=false`) and again after `close()` (at shutdown). Await `connect()` before
  reading it, read it after an add, or make the connection eager. A test that inspects the kept
  jobs after shutdown keeps a reference taken while the connection is open
  (`const jobs = queue.native;`).
- A driver says whether its connections open at bootstrap when nothing else decides in
  `static defaultEager` (`false` on `QueueBase`, `true` on `QueueMemory`); a connection's own
  `eager` and `QUEUE_EAGER` win over it.
- A required connection whose first open on a call fails gives that call the error; the next call
  tries again. An optional one is marked down and tried again in the background (see "Optional
  connections").

## Adding and running jobs

```ts
const id = await queues.get().add('emails.send-welcome', {
  data: { userId },
  delayMs: 60_000, // no sooner than in a minute
  priority: 10, // 0 to MAX_PRIORITY; higher goes first
  key: `welcome-${userId}`, // added once until that job is finished; its id is answered again
});

await queues.get().process({
  queue: 'emails.send-welcome',
  concurrency: 5,
  handler: async (job) => {
    await job.progress(50); // on a driver with progress
  },
});

await queues.get().findJob('emails.send-welcome', id); // { state, attempts, progress }
```

- Queue names are `<domain>.<command>` in kebab-case.
- Every job runs in a `queue` context with the correlation id of the call that added it;
  `messaging` holds the driver, the queue, the job id and the try.
- A driver says what its system cannot do: `hasPriority`, `hasProgress`, `hasJobState`,
  `hasUniqueKey`, `hasCancel`; a priority above 0, `job.progress`, `findJob`, a `key` and
  `cancel` are refused there.
- A rejection is a failed try. An error that trying again does not change fails the job at once
  (queue-t50, queue-t313): a `ValidationError` and an error of a client status (4xx) other than 408,
  409, 423, 425 and 429, such as `EmailRejectedError` (422) of `@leyyo/email` or
  `RecordNotFoundError` (404). A handler ends the tries of its own case by throwing a 4xx error class
  (`class InvoiceVoidError extends UnprocessableContentError {}`); 408, 409 (a conflict a fresh read
  resolves), 423, 425 and 429 are tried again. After its last try a job
  stays `failed` (`JobState`: `waiting`, `delayed`, `active`, `completed`, `failed`).
- `throttleMs` with a `key` is a throttle: once a job with the key is added, adds of the key within
  the window add nothing and answer its id, also after it finished (`hasKeyWindows`: BullMQ counts
  the window from the first add; pg-boss in clock slots of whole seconds, so a second job may come
  sooner there).
- `debounceMs` with a `key` is a debounce: adds of the key within the wait collect into one job,
  which runs once, `debounceMs` after the last add, with the data of the last add (queue-t62). Each add
  replaces the data and starts the wait again, and answers the id of the job that waits now (on
  BullMQ every add moves it to a new id; pg-boss keeps it). An add while the job runs starts a new
  debounced job, so a change made during a run is never lost (queue-t63). Not together with `throttleMs` or
  `delayMs` (`hasDebounce`: BullMQ, pg-boss). There is no longest wait (lodash's `maxWait`;
  BullMQ has none): adds that never stop keep the job waiting.

  ```ts
  // reindexes a product once its changes stop for 5 seconds
  await queue.add('products.reindex', { data: { id }, key: `product-${id}`, debounceMs: 5_000 });
  ```

- `group` on a job and `groupConcurrency` on a worker: at most that many jobs of one group run at
  a time, over every worker (`hasGroups`: pg-boss; BullMQ has groups only in its paid version).
- `rateLimit: { max, durationMs }` on a worker: at most `max` jobs start in `durationMs`, over every
  worker of the queue (`hasRateLimit`: BullMQ's limiter).
- `listFailed(queue, { limit, offset })` answers `{ items, pagination }` of the failed jobs, the
  latest first (`id`, `attempts`, `reason`, `failedAt`; `reason` is the FQN of the error class of
  the last try, as the answers name it (`leyyo.queue.QueueTimeoutError`, through `contractNames`
  of `@leyyo/core`), or the class name of a class without one (`Error`; an error class of the
  application without an FQN with the warning `leyyo.core.fqn.missing`), a revived error the name
  it came with; never its message or stack, which no driver keeps; queue-t60, queue-t186); `retryFailed(queue, ids)` runs them again
  with all their tries, `removeFailed(queue, ids)` deletes them; other ids are skipped
  (`hasFailedJobs`: BullMQ, pg-boss; SQS keeps them in `<name>--failed`).
- `addFlow([...])` adds jobs that wait for others: each runs once the jobs of its `dependsOn`
  completed, in any queues, and the ids come back by `ref`. A flow is a tree (a job is waited for
  by one job at most); a job whose dependency failed for good never runs (`hasFlows`: BullMQ
  flows, pg-boss `flow`; on a Redis Cluster a BullMQ flow keeps its jobs in one queue, and pg-boss
  releases a job at its next flow check, 5 seconds by default; queue-t275).

  ```ts
  const ids = await queue.addFlow([
    { queue: 'reports.build', ref: 'report', data: { id }, dependsOn: ['sales', 'stock'] },
    { queue: 'reports.fetch', ref: 'sales', data: { id, part: 'sales' } },
    { queue: 'reports.fetch', ref: 'stock', data: { id, part: 'stock' } },
  ]);
  ```

- `delayMs` (and `debounceMs`) up to the driver's longest delay, `maxDelayMs` (SQS 900000; BullMQ
  and pg-boss have none): a longer one is refused when the job is added
  (`leyyo.queue.delay-too-long`), never shortened (queue-t202, queue-t205). A long wait, a time of day or a job tied to
  records belongs to `@leyyo/delayed` (leyyo/delayed-mono); the queue has no `runAt`.
- `deadline` is the time after which a job is not run anymore, a `Date` or epoch milliseconds,
  given per job. It travels in the job's `Deadline` header (ISO 8601 in UTC, written by
  `callDeadline.toMessage` of `@leyyo/core` 2.0.266 or later; `headers` may not set it,
  `leyyo.queue.reserved-header`; a value that is no time is
  `leyyo.core.call-deadline.invalid-time`). It is never taken from the deadline of the call that
  adds the job (`Request-Timeout`): a job added by a request is meant to outlive it. The base reads
  it when a worker takes the job, for every try and on every driver, also for a job a platform
  pushes: a job taken after it is not run, fails for good with `QueueJobExpiredError` (410, its
  name the `reason` in `listFailed`) whatever tries are left, is logged (`a job past its deadline
is not run and fails`) and counted in `queue_jobs_expired_total`, never as a try; its `event-id`
  is not claimed. A job taken in time runs with the time left as the deadline of its call
  (`callDeadline.remainingMs`, `callDeadline.signal`), so the calls it makes send it on; the job's
  own `signal` still ends at `jobTimeoutMs` only. A deadline that cannot be read is no deadline. A
  job added with `tx` keeps its deadline through the outbox (queue-t325 to queue-t330).

  ```ts
  // A one-time code nobody can use after five minutes: sending it later only confuses.
  await queue.add('sms.send-code', { data: { phone, code }, deadline: Date.now() + 300_000 });
  ```

- `cancel(queue, id)` takes a job out before it runs: one that waits, is delayed or waits for its
  next try is removed (`true`) and frees its key; a job that runs finishes, and one that ended, an
  unknown id or a job of a flow answers `false` (`hasCancel`: BullMQ, pg-boss; SQS and QStash
  refuse it with `leyyo.queue.no-cancel`).

  ```ts
  const id = await queue.add('orders.remind-payment', { data: { orderId }, delayMs: 3_600_000 });
  await queue.cancel('orders.remind-payment', id); // the order was cancelled
  ```

### Jobs added in the transaction of a record (outbox)

An `add` after a record was saved is two writes on two connections: with the queue down, the record
is saved and its job is lost (503). With `tx` the job is written into an outbox of `@leyyo/outbox`
in the caller's transaction, so the job is committed or rolled back with the record; the outbox's
relay adds it to the queue once the transaction committed and the queue is reachable
(queue-t297).

```ts
import { OutboxSql } from '@leyyo/outbox-sql';

OutboxSql.create().configure({ sql: 'main' }).attach(); // the outbox `main`, in the setup

await sqls.get('main').transaction(async (tx) => {
  await tx.execute('INSERT INTO customers (id, email) VALUES ($1, $2)', [id, email]);
  await queues.get().add('emails.send-welcome', { data: { customerId: id } }, { tx });
});
```

- The jobs go into the outbox `main`; `.outbox('billing')` of the setup names another one
  (queue-t298). A name never attached fails the caller with `leyyo.outbox.unknown`. Without an
  attached `main`, `@leyyo/outbox` keeps the jobs in memory and adds them after the commit, which
  it allows only in `development` and `test` (see its README).
- Without `tx` nothing changes: the job goes to the queue at once (queue-t284). The job is checked
  as any add, so a wrong job fails the caller's call and its transaction, not the relay later
  (queue-t285).
- `add` answers the job's id in the outbox, not in the queue; it travels as the job's `event-id`
  header, and the worker drops a second copy (see "Second copies of a relayed job" below). `addMany` and the methods of
  a dispatcher (`DispatchOptions`: `mails.sendWelcome(data, { tx })`) take `{ tx }` too; `addFlow`
  does not.
- Jobs with the same `key` reach the queue in the order they were written; the job keeps the
  correlation id of the call that added it; a `delayMs` counts from the relay's add.
- The relay, its retries, parking, metrics and health check are the outbox's: `OutboxHost` of
  `@leyyo/outbox` runs them, and `OutboxSettings` tunes them.
- An isolated worker adds no job in a transaction (`leyyo.queue.outbox-isolated`).

#### Second copies of a relayed job

The relay may add a job twice: the delete of its outbox row failed, and another pod sent it again
after the lease. The worker drops such a copy (outbox-65): before a job with an `event-id` header
runs, the connection claims its event, and once the handler succeeded it marks the event finished
for `eventWindowMs` (24 hours by default, `QUEUE_{DRIVER}_EVENT_WINDOW_MS`, `0` turns it off).

- A job whose event a job of its queue finished within the window is answered as done without
  running its handler, logged at `info` (`a job whose event was finished or runs in another job is
dropped`, with `jobId` and `eventId`) and counted in `queue_jobs_duplicate_total`, never as a try
  (queue-t314).
- Only a success finishes an event: a failed try leaves it to its own retry, which claims it again
  (queue-t315).
- A copy taken while another job of the event runs is dropped too: the claim holds the event for
  the longest a try runs (`jobTimeoutMs` and `jobGraceMs`) and lets only the same job (its retries)
  take it again (queue-t317). The first job carries the event to the end, with its own retries; if
  its worker dies, the queue gives that job again, and its claim either holds or has run out.
- A job without the header, and any job with `eventWindowMs: 0`, is never dropped; past the
  window a copy runs again (queue-t316).
- A claim that fails (the server does not answer) fails the try, which is tried again: running it
  could run it twice. A finish that fails is logged as a warning; the job stays done.

Where the events are kept:

| Driver      | Store                                                                                      |
| ----------- | ------------------------------------------------------------------------------------------ |
| BullMQ      | a Redis key per event, `<keyPrefix>:{<queue>}:leyyo-event:<event id>`, with a time to live |
| pg-boss     | the table `leyyo_event` in its schema, made on first use; old rows deleted once a minute   |
| SQS, QStash | the memory of the process: a copy is dropped only when the same pod takes it               |
| memory      | the memory of the process                                                                  |

A driver keeps them elsewhere by overriding `eventLedger()` (`EventLedger`: `claim`, `finish`).

## Workers and dispatchers

```ts
@Worker()
export class WelcomeMailWorker {
  @OnJob('emails.send-welcome', { concurrency: 5 })
  @Input(SendWelcomeDto)
  @Output('undefined') // or `leyyo extract`: a handler's output is always typed
  async send(data: SendWelcomeDto, ctx: HandlerContext): Promise<void> {
    const job = ctx.get(QUEUE_JOB); // id, attempt, headers, progress
  }
}

@Dispatcher()
export class MailDispatcher {
  @Enqueue('emails.send-welcome')
  @Input(SendWelcomeDto)
  sendWelcome(data: SendWelcomeDto, options?: DispatchOptions): Promise<string> {
    return enqueued(data, options);
  }
}

// The caller injects the dispatcher and gives it an instance of the input class.
@Injectable()
export class SignupService {
  @Inject(MailDispatcher)
  private accessor _mails!: MailDispatcher;

  async welcome(customer: Customer): Promise<void> {
    const data = new SendWelcomeDto();
    data.customerId = customer.id;
    data.email = customer.email;
    await this._mails.sendWelcome(data); // the id of the job
  }
}
```

- The data of a dispatcher is an instance of its `@Input` class, built field by field as above. An
  object literal in its place (`sendWelcome({ customerId, email })`) compiles, but fails the
  typescript-eslint rule `no-unsafe-class-instance-assignment` where a project turns it on ("This
  object literal is used where an instance of class `SendWelcomeDto` is expected"), and a literal
  is no instance for code that reads its class.
- Data that does not pass `@Input` is not added by a dispatcher, and fails a job at once in a
  worker. A queue has one worker method per process.
- The headers of a job, names in lower case, are the request of its caller (`CALL_REQUEST` of
  `@leyyo/core`), as the headers of a broker message are: middleware that reads the request
  (`@Authenticate` of `@leyyo/security`, `@Idempotent` of `@leyyo/caller-idempotency`) reads what
  the dispatcher sent (`queue.add(name, { data, headers: { 'idempotency-key': 'k-1' } })`).

### Dispatchers in an isolated worker

A class marked `@Isolated()` of `@leyyo/core` runs its calls in a worker of their own (the README
of `@leyyo/core`, "Isolated workers"); the scheduler runs its `@Lazy() @Isolated()` jobs so. A
worker opens no queue connection: its adds and its calls on jobs go to the main thread, which makes
them on its open connection of the same name (`isolated.relay` of `@leyyo/core`).

```ts
@Isolated()
@Fqn(FQN)
export class MailReport {
  async build(orderId: string): Promise<string> {
    // ... the heavy work
    return new ReceiptDispatcher().send({ orderId }); // added by the main thread, its id answered
  }
}
```

- What goes to the main thread, under these relay names:

  | Call                                                                   | Relay                       |
  | ---------------------------------------------------------------------- | --------------------------- |
  | the `@Enqueue` methods of a `@Dispatcher`, `add`, `addMany`, `addFlow` | `leyyo.queue.add`           |
  | `listFailed`                                                           | `leyyo.queue.list-failed`   |
  | `retryFailed`                                                          | `leyyo.queue.retry-failed`  |
  | `removeFailed`                                                         | `leyyo.queue.remove-failed` |
  | `findJob`                                                              | `leyyo.queue.find-job`      |
  | `cancel`                                                               | `leyyo.queue.cancel`        |

  The main thread makes the call on the connection the dispatcher or the connection names (`main`
  without one); `QueueHost` registers these handlers at bootstrap and removes them at shutdown.

- The worker gets the answer of the main thread: the id of the job, the ids of `addMany` in their
  order, the ids of a flow by `ref`, the page of `listFailed` (`FailedJobPage`, its `failedAt` an
  ISO text as the API says), the `JobInfo` of `findJob` or `undefined`, whether `cancel` removed
  the job. The checks are the main thread's: a page out of range is corrected there, a wrong id or
  queue name is refused there, a driver without failed jobs refuses there.
- The jobs are added in the context of the worker's call: they carry the worker's correlation id,
  trace and propagated fields (queue-t245, queue-t323): with a tracer the relayed add runs in a
  span `relay leyyo.queue.add` of the worker's trace, so its `traceparent` continues it
  (`@leyyo/core` 2.0.248 or later). The headers, the metrics and the queue policy are the main
  thread's, as for its own adds.
- A relayed add takes about 43 µs awaited one by one and about 22 µs each when many go at
  once, against about 3.6 µs on the main thread (memory queue, 1000 a round on a queue of its own; `bench/relay.bench.ts`, `npm run bench`; Apple M3 Max, Node.js 26.12.1, 2026-12-16;
  the worker's start taken off).
- The data crosses as the JSON the connection would send. The adds of one worker start in the
  order it made them, also when it starts them at once without awaiting each (queue-t322).
- An add that fails on the main thread fails in the worker with its error, revived as its class
  (a reserved header is `leyyo.queue.reserved-header`, as on the main thread). Its stack ends
  with `at <isolated main thread> (relay leyyo.queue.add)`.
- An abort of the worker's call rejects an add still waiting; an add the main thread already
  began is not stopped and the job may still be added.
- In a worker `QueueHost` does nothing: no connection opens and no queue worker starts.
- A connection taken by hand needs nothing attached in the worker: there `queues.get('mails')`
  answers a stub of the main thread's connection of that name, which opens nothing and relays the
  calls above (`queues.list()` stays empty). A name the main thread has not attached fails the
  call with `leyyo.queue.not-found`. What only an open connection does (`native`, `connect`,
  `ping`, `process`) is `leyyo.queue.relayed-connection` there; the stub's `has*` flags are all
  `true`, since the main thread's driver decides. A connection attached in the worker itself
  relays its calls the same way.

### Jobs pushed by a platform

Where a platform hands the jobs over instead of being polled (an edge queue consumer, a function a
queue triggers, a hosted queue's webhook), the workers run in `push` mode: no worker of the driver
starts, and the platform's messages go to `workers.deliver(...)`, which runs each through the
`@OnJob` method of its queue and answers a `JobOutcome` per job, in order.

```ts
workers.useMode('push'); // before the start: QueueHost mounts the workers this way

export default {
  async queue(batch) {
    const jobs = batch.messages.map((m) => ({
      id: m.id,
      value: m.body,
      headers: m.headers,
      attempt: m.attempts,
      retries: 3,
    }));
    const outcomes = await workers.deliver('emails.send-welcome', jobs); // { connection } too
    batch.messages.forEach((m, i) => {
      const outcome = outcomes[i];
      if (outcome?.isOk) m.ack();
      else if (outcome?.isFinal)
        m.ack(); // failed for good: no retry
      else m.retry();
    });
  },
};
```

- `WireReceived` (the job handed over) and `JobOutcome` (`isOk`, a failed try, or `isFinal`) are
  stable public contracts. The platform keeps the retries; nothing is tried again in the process.
- `concurrency` holds in the process, the other jobs of a batch waiting for a slot. A try that timed
  out is answered once its handler ended, so the platform never gives the job to another worker
  while it still runs here (queue-t269).
- A stopped, paused or closed worker, and the pool after a shutdown, answer every job as a failed
  try with `QueueWorkerStoppedError`, so the platform delivers it again.
- A queue without a pushed worker is `leyyo.queue.no-push-worker`; `deliver` on a pulling worker is
  `leyyo.queue.not-push`. A pushed worker takes no `groupConcurrency` or `rateLimit`: the platform
  sets those. Without `QueueHost`, `queue.process({ queue, mode: 'push', handler })` answers a
  `Processor` whose `deliver(jobs)` does the same.

### Queue policies

A queue may be given by its policy (`MessagingPolicy` of `@leyyo/core`, section 7.2 of
`docs/hooks.md` of leyyo/common-mono) wherever it is given by its name: `process`, `add`,
`addMany`, `findJob`, `declare`, `@OnJob`, `@Enqueue`. The owner keeps it in its types package:

```ts
export const SendWelcome = {
  target: 'emails.send-welcome',
  owner: 'mail-service',
  access: { writers: ['user-service'], readers: ['mail-service'] },
  category: 'mail',
} as const satisfies MessagingPolicy;

@OnJob(SendWelcome)
```

- A worker, or a declared producer, outside the policy fails with the developer error
  `leyyo.core.messaging.not-allowed`; a job added outside it is still added, with one warning.
- A producer is declared at bootstrap for every `@Enqueue` method (`dispatchers.declare()`, called
  by `QueueHost`), or by `queue.declare(target)`.
- The endpoint records carry the policy, and `isOutsidePolicy` when the service is outside it.

### Lazy workers

A class of `@Worker` is imported at start, since its decorators must run for it to be known. A
worker that runs a rare job with a heavy class (a monthly report, an export, a large library) need
not be in memory on every pod until that job comes. A lazy worker is declared by the FQN of its
class with `workers.lazy(entry, options)` and found through a unit of `@leyyo/core` (`defineUnit`,
the catalog): its queues start at start like any worker's, and its file is imported only when its
first job comes, pulled or pushed.

```ts
// report.worker.ts: the class declares nothing on @Worker or @OnJob but queues
@Fqn('velo.reports.ReportWorker')
@Worker()
export class ReportWorker {
  @OnJob('reports.build-report')
  @Input(BuildReportDto)
  async build(data: BuildReportDto, ctx: HandlerContext): Promise<void> { ... }
}

// reports.unit.ts: imported at start; it names the file without importing it
import { defineUnit } from '@leyyo/core';
import { workers } from '@leyyo/queue';

export const reportsUnit = defineUnit('velo.reports.ReportsUnit', {
  entries: { 'velo.reports.ReportWorker': () => import('./report.worker.ts') },
});

workers.lazy('velo.reports.ReportWorker', {
  queues: ['reports.build-report'],
  connection: 'reports', // optional, as on @Worker
  concurrency: 2, // optional, as on @OnJob; 1 by default
});
```

- **One source.** `workers.lazy` takes the option of `@Worker` (`connection`), that of `@OnJob`
  (`concurrency`; `LazyWorkerOptions`) and `queues`, by name or by their policy, and is the
  worker's only declaration: the class has `@Worker()` without options and an `@OnJob(queue)`
  method without options for each declared queue. `entry` is the FQN or its `lazyEntry` handle.
- **One concurrency.** `concurrency` holds for every queue of the declaration, each queue running
  that many jobs at once; queues that need another go into another class. Retries stay per job
  (`retries` of `add`), as for every worker.
- **Declaring.** `workers.lazy` is called where the units are defined, before the application
  starts. It refuses at once a malformed FQN (`leyyo.queue.invalid-worker`), an empty `queues`
  (`leyyo.queue.no-queues`), a `concurrency` that is no positive integer
  (`leyyo.queue.invalid-options`), an FQN declared already (`leyyo.queue.duplicate-worker`) and a
  call after the workers were prepared at bootstrap (`leyyo.queue.lazy-after-start`).
- **At start** nothing is imported. An FQN that no unit lists stops the start
  (`leyyo.queue.lazy-without-unit`), and a queue that another worker runs on the same connection
  too stops it as well (`leyyo.queue.duplicate-queue`). Each declared queue starts like an
  `@OnJob` method: pulled, the worker is an inbound user of its connection, so the connection
  opens at bootstrap, and it is held back like any worker while listeners are off
  (`workers.held()` names its FQN); pushed (`workers.useMode('push')`), `workers.deliver(...)`
  takes its jobs.
- **The first job** loads the unit through the catalog into the application's container and
  compiles the class, once: concurrent jobs share the load, later ones find it loaded, and the
  load is logged at `info` (`lazy worker loaded`, with `loadMs`).
- **A failed load** fails that try of the job, never the worker: a pulled job is tried again
  (its `retries`), each try loading again, and then stays `failed` like any failure; a pushed job
  is answered as a failed try (`isOk: false`, `isFinal: false`), so the platform delivers it again (queue-t235, queue-t236).
  The next job loads again. A module that does not load gives `leyyo.queue.lazy-load-failed` (with
  its cause), a target that is no class of `@Worker` `leyyo.queue.lazy-not-a-worker`, a class whose
  `@OnJob` queues differ from the declared ones `leyyo.queue.lazy-queues-mismatch` (with the
  `unhandled` and `undeclared` queues), and a class with options on `@Worker` or `@OnJob`
  `leyyo.queue.lazy-declared-twice`.
- **Imported early.** A class that other code imports before the start is still the lazy worker:
  it is started once, by its declaration, never mounted as an eager one too; options on its
  `@Worker` or `@OnJob` then stop the start (`leyyo.queue.lazy-declared-twice`; queue-t236). A class of
  `@Worker` that `workers.lazy` does not name stays eager, unless it is marked
  `@Lazy()` (below).
- **A unit loads as a whole.** The catalog imports every entry of the worker's unit; a worker that
  should load alone has a unit of its own. Loaded code stays until the process ends: JavaScript
  cannot unload a module.
- The declaration rests on `lazyHost` of `@leyyo/core`, as `listeners.lazy` of `@leyyo/broker` and
  `scheduler.lazy` of `@leyyo/scheduler` do: the same check at start, one shared load and a failed
  load tried again.

#### A worker marked `@Lazy()`

A class marked `@Lazy()` of `@leyyo/core` keeps its declaration where an eager worker has it, on
the class, and needs no `workers.lazy` call and no unit: `leyyo extract` reads the class and writes
its record into `src/leyyo/gen/lazy.ts`, which `main.ts` imports first. The record holds what the
decorators were given, so the start knows the worker without importing its file.

```ts
// report.worker.ts: never imported at start (other code uses `import type` only)
@Fqn('velo.reports.ReportWorker')
@Lazy()
@Worker({ connection: 'reports' })
export class ReportWorker {
  @OnJob('reports.build-report', { concurrency: 2 })
  @Input(BuildReportDto)
  async build(data: BuildReportDto, ctx: HandlerContext): Promise<void> { ... }

  @OnJob('reports.send-report')
  @Input(SendReportDto)
  async send(data: SendReportDto): Promise<void> { ... }
}

// its record in src/leyyo/gen/lazy.ts (kind 'worker'), written by leyyo extract
data: {
  options: { connection: 'reports' },
  methods: [
    { member: 'build', args: ['reports.build-report', { concurrency: 2 }] },
    { member: 'send', args: ['reports.send-report'] },
  ],
},
```

- **The record.** Its kind is `worker` and its `data` holds `options`, those of `@Worker`, and
  `methods`, one `{ member, args }` per `@OnJob` method with the arguments of `@OnJob` as
  written, sorted by method and then by arguments. `@OnJob('q', undefined)` and `@OnJob('q')`
  give the same record. `leyyo extract` writes it from literal values only: queue names,
  options or policies written inline. A constant or a policy imported from elsewhere is reported
  by `leyyo extract` and the class is left out, as is a class without an `@OnJob` method. Never edit
  the generated file by hand.
- **Inherited handlers.** The record holds the `@OnJob` methods of the class and of the classes
  of the package it extends, as the core reads them from the loaded class
  (`lazyRecords.hostDataOf`): a method with `@OnJob` replaces the base's handler on the same
  member, and an override without the decorator keeps the base's. A change on a base class makes
  the record stale for `leyyo extract --check`. A base class that is no class of the package (one of a
  published package) is reported by `leyyo extract`, since its decorators cannot be read from the
  source, and the class is left out.
- **At start** the queues of its methods start from its record (`lazyRecords.of('worker')`) on
  the connection of its `@Worker`, through the same path as `workers.lazy`, and nothing is
  imported. Each queue keeps the concurrency of its own `@OnJob` (1 without one), as on an eager
  worker; the one `concurrency` of `workers.lazy` does not apply. The class loads on its first
  job, once, and is logged as `lazy worker loaded`; a failed load is a failed try, as for
  `workers.lazy`.
- **A stale record.** When the class loads, its declaration is compared with its record
  (`lazyRecords.verify` of `lazyRecords.hostDataOf`). A record that differs (`leyyo extract` was not
  run after the class changed) is the developer warning `leyyo.core.lazy.stale.record`; the
  worker keeps the recorded queues and concurrency until the next start. A job of a recorded queue
  that the class no longer runs fails its try with `leyyo.queue.lazy-queues-mismatch` (the
  `queue` named), is retried by its `retries` and then stays `failed`, never done unrun (queue-t241); retry it
  after `leyyo extract` and a new start. A queue the class added is not taken until then.
- **Loaded at start.** With `LEYYO_LAZY=off` (tests), or when other code imported the class before
  the start, the worker is mounted as an eager one, from its class (its options, queues and
  concurrency), and its record is only compared with it, with the same warning when it is stale.
- **One declaration.** A class with a record that `workers.lazy` declares too stops the start
  (`leyyo.queue.duplicate-worker`): keep one of the two. A record without a queue stops it too
  (`leyyo.queue.no-queues`), and a recorded concurrency that is no positive integer is
  `leyyo.queue.invalid-options`, as on `@OnJob`.

#### A worker marked `@Lazy() @Isolated()`

A lazy worker marked `@Isolated()` of `@leyyo/core` too (common-1463) is never loaded on the main
thread: every job runs in a `worker_threads` worker of its own that ends after the job, so a rare
heavy job frees what it imported (queue-t258). The main thread takes the job from the connection, with the
queues and concurrency of the record, as for any lazy worker; the worker thread loads the class,
compiles the `@OnJob` method of the job's queue and runs it in the event context the connection
opened (correlation id, messaging fields, headers as `CALL_REQUEST`), with `ctx.get(QUEUE_JOB)`
as on the main thread.

- The job's `signal` (its timeout, the stop of its worker) aborts the worker thread's signal
  (`isolated.signal`); `job.progress(percent)` there goes to the main thread, which saves it.
  **Behaviour change (2026-12-25):** a stop only tells the worker thread: `isolated.signal` aborts, but
  the job may end its work within the stop's wait and is then done, and the calls it makes are not cut
  (queue-t382). Before, a deploy ended it at once. The timeout still ends it.
- An error of the job is revived as its class and fails the try, which is retried as any.
- Adds and publishes of the job go out on the main thread's connections (the relay above).
- A job costs a worker start (about 70 ms plus the imports of the class); keep it for rare work.

## Optional connections

Every connection is required: one that opens at bootstrap and cannot stops the start, and one
left for its first add fails that call, the next call trying again. A connection the application
can run without says so where it is defined:

```ts
QueueBullmq.create('reports').configure(QUEUE_BULLMQ_CONFIG).optional();
```

When it cannot open (at bootstrap or on its first call), it is logged once as down (`connections` of `@leyyo/core`) and tried again
in the background; its calls (`add`, `addMany`, `findJob`, ...) fail at once with
`QueueUnavailableError` until it is back, logged once too. A call that fails with
`QueueUnavailableError` marks it down the same way. Its workers do not stop the start: they start
once the connection is back (started back through the restore of its connection, `ConnectionSpec.restore` of `@leyyo/core`): one that fails to start, with any error, keeps
waiting and is tried again with backoff (1 s doubling up to 30 s; queue-t256), and the health check is `DOWN`
with the waiting classes in `waiting` and `connection: 'restoring'` until all are started; a
developer error (a mistake of the setup) is dropped and logged as `error`. Its health check shows `required: false`, and `usedBy` lists its
`@Worker` and `@Dispatcher` classes.

## Health and metrics

`QueueHost` gives every connection a non-critical health check, `queue-<name>` (`Queue.ping`: a cheap call within `callTimeoutMs` —
BullMQ a Redis `PING`, pg-boss `SELECT 1`, SQS one page of `ListQueues`), through `healthChecks` of `@leyyo/core`, and `queueMetrics`
measures the jobs through `metricFactory` of the core. `@leyyo/app-infra` plugs into these
contracts when the application imports it, so the checks show on `/infra/ready` and the metrics on
`/infra/metrics`; the package never imports it (queue-t271). A host probes a connection known to be down with `ping`
while its client is connected, else with `connect`.

Past the ping the check looks at the workers of the pod (`queue.workers()`) and lists them in its
details: `queue`, `status`, `handling` (the jobs in hand) and, where the driver reads it cheaply,
`waiting` (the jobs of the queue no worker took yet, one call: BullMQ its waiting and prioritized
lists; pg-boss a live count of the due jobs not yet taken, as pg-boss's own counts are refreshed by
its maintenance only; SQS `ApproximateNumberOfMessages`; QStash none). A worker is alive while it takes jobs, whether or not a handler runs. `status` is
`running`, `starting`, `paused` (held by a pause of the hub, not a failure) or `down`: it ended by
itself, or a resume failed and is tried again in the background. A `down` worker makes the check
`DOWN`; the check is not critical, so the service turns `DEGRADED` and keeps its traffic. A count
that could not be read is left out, never a failure; the count read at a check is also the gauge
`queue_jobs_waiting` (queue-t272, queue-t199). A pod without workers reports the ping alone.

An optional connection left for its first add is `UP` with the details `{ connection: 'idle' }`
until it opens; a required one is opened by its check, so a server that is down reads `DOWN`
before the first add (queue-t219). Workers held back on a connection are listed under `held`, never `DOWN`:
`{ connection: 'idle', held: ['MailWorker'] }` before it opens, `{ held: [...] }` (next to
`workers` when the pod runs some) once it is open (queue-t222).

| Metric                       | Labels                          |
| ---------------------------- | ------------------------------- |
| `queue_jobs_added_total`     | `connection`, `queue`           |
| `queue_jobs_processed_total` | `connection`, `queue`, `result` |
| `queue_job_duration_seconds` | `connection`, `queue`           |
| `queue_jobs_waiting`         | `connection`, `queue`           |
| `queue_jobs_duplicate_total` | `connection`, `queue`           |
| `queue_jobs_expired_total`   | `connection`, `queue`           |

Every try of a job is counted once. `result` is `completed`, `retried` (the try failed and the job
is tried again) or `failed` (the last try failed, or a failure no try fixes, such as a
`ValidationError` or a client error, queue-t313). The duration is that of one try. Without a metrics package plugged into the core (the
application imports no `@leyyo/app-infra`) nothing is measured.

## Tracing

With a tracer plugged into the core (`@leyyo/app-otel`), every try of a job runs in a span
`process <queue>` (with that tracer a `CONSUMER` span), a child of the trace the job carries in its
`traceparent` header, which `add` writes from the active span; a job without one starts a trace of
its own. The trace context is read whether or not the connection trusts the baggage.

- The span of the worker method (the handler's span of `@leyyo/core`) is a child of the `process`
  span, and the lines written after the handler (its failure) carry the trace ids.
- The span ends with the call attributes of the job's `queue` context, among them
  `messaging.system` (the driver), `messaging.destination.name` (the queue),
  `messaging.message.id` (the job id), `ctx.kind` (`queue`) and `ctx.correlationId`; a try that
  failed ends it with its error.
- Without a tracer nothing is started and nothing changes.

## Hooks

An application that keeps a registry of its sources (or any other listener) attaches hooks to the
pool; they are told when a queue connection opens and closes:

```ts
queues.hook({ opened: (e) => registry.add(e), closed: (e) => registry.remove(e) });
queues.hook(transport, { digestKey: { id: 'k1', secret: hookKey } }); // a HookTransport
```

`opened` (`SourceOpened`) carries the area (`queue`), the driver (`tech`, its class), the name, how
it was configured (options or a config, its section and where each key came from), the resolved
options and whether `.native(...)` was given, and the connection of another area it shares
(`sharedWith`: the attached `CacheIoredis` of BullMQ, the `SqlPostgres` of pg-boss); `closed`
(`SourceClosed`) carries how long it was open. A field marked `@Secret()` in the driver's config
(the password of pg-boss's PostgreSQL) goes out as an HMAC digest with the hook's `digestKey`, and
is left out without one; objects only code gives are left out too. A transport sends them on
`queue.opened` and `queue.closed`. Hooks never delay or fail the queue connection; nothing is built
while none is attached (queue-t273, queue-t86). The contract is in `docs/hooks.md` of leyyo/common-mono.

A hook is attached at three levels:

| Level          | Call                                                         | Reaches                      |
| -------------- | ------------------------------------------------------------ | ---------------------------- |
| every source   | `sourceHooks.hook(h, { override? })` of `@leyyo/core`        | every connection, any area   |
| the queue area | `queues.hook(h, { override? })`                              | every connection of the area |
| one connection | `QueueBullmq.create('jobs').configure(...).hook(h).attach()` | that connection only         |

A connection without hooks of its own sends to the defaults (every source, then the area). A
connection with hooks of its own sends only to them; a default attached with `override: true` takes
its events anyway, and its own hooks are skipped then. `.hook(...)` may be called several times on a
setup, each call adding a hook. The precedence is in section 1.1 of `docs/hooks.md` of
leyyo/common-mono.

`QueueHook` is a `MessagingHook`, so the hooks also hear of the endpoints of a connection (section
7 of `docs/hooks.md`): a worker is a `reader` of its queue, declared when it starts
(`endpointDeclared`, with the `reason` of `process(...)` when it has one) and observed at its first
job (`endpointObserved`); a producer is a `writer`, declared at bootstrap for every `@Enqueue`
method or by `queue.declare(target)`, and observed at its first `add`. Each is sent once
per process and again every 7 days; a job costs one boolean write (queue-t89). A transport sends them on
`queue.endpoint-declared` and `queue.endpoint-observed`.

Without a hook that would take them nothing is kept or sent (2026-12-23). A hook attached after
the workers started and the producers were declared (`queues.hook`, `sourceHooks.hook`, `hub.use`)
still learns them: the attached connections are read again once, their living workers and their
declared producers (queue-t346, queue-t348); without a hook they are never read (queue-t347). A
worker that stopped, a producer that only added (it is told as observed with its next job) and a
closed connection are not among them. A closed connection gives nothing; opened again, it gives the producers
declared before the close again (queue-t349, with the transport of the hub as the late hook).

```ts
await queue.process({
  queue: 'emails.send-welcome',
  reason: 'welcomes every new user',
  handler: (job) => send(job.data),
});
```

### Pausing workers

With `HUB_MESSAGING_COMMANDS=queue` the workers take the pause and resume of the hub
(`queue.pause-reader`, `queue.resume-reader`; leyyo/common-mono's `docs/hooks.md`, section 7.4). A
command names workers by `service`, `pod`, `source` (the connection) and `target` (the queue); a
paused worker is stopped, after its running jobs (their signals are not aborted), and starts
again on a resume. Its jobs keep
waiting in the queue meanwhile, so none is lost; only QStash, which pushes its jobs, counts a try
for each delivery to a paused worker (see `@leyyo/queue-qstash`). A pod takes the pauses that hold when it starts,
and a worker started later starts paused when one holds; a pause that comes while a worker starts
reaches it too. A resume whose worker cannot start is logged and leaves that worker paused, so the
next resume tries again; the other workers still resume. The new state goes up as
`queue.endpoint-paused` and `queue.endpoint-resumed`, with the command's `reason` and `by`.

## Tests

`QueueMemory` of `@leyyo/queue/testing` (`QueueMemory.create().configure({}).attach()`) behaves as a server would and keeps every job in `native`; `drain()` waits for the running jobs and their retries. It opens at bootstrap unless `eager: false`, and `native` is readable only while it is open (see "When a connection opens").
It is a test helper and stays there: only tests import `/testing`. While developing, the
application runs on a driver against a local server (PostgreSQL for pg-boss, Redis with AOF for
BullMQ, ElasticMQ for SQS), as it will in production; `main.ts` never imports a testing entry
point.
Drivers run `queueSuite` against their server.

<!-- lists:start -->

## Environment variables

| Key               | Type                 | Default    | Secret | Aliases |
| ----------------- | -------------------- | ---------- | ------ | ------- |
| `QUEUE_EAGER`     | boolean \| undefined | (optional) |        |         |
| `QUEUE_LISTENERS` | boolean \| undefined | (optional) |        |         |

`QueueConfig` (`QUEUE_CONFIG`), read for every queue connection of the process; set, each wins over
the same key of a connection (`QUEUE_{DRIVER}_EAGER`, `QUEUE_{DRIVER}_LISTENERS`) and over its
`.configure(...)`.

## Errors

The error classes the package defines.

| Error                      | Status | Extends                     | Message                                                                        |
| -------------------------- | ------ | --------------------------- | ------------------------------------------------------------------------------ |
| `QueueAuthenticationError` | 500    | `BaseError`                 | Queue connection {{connection}} refused the credentials or a grant ({{op}})    |
| `QueueBatchError`          | 500    | `BaseError`                 | Queue connection {{connection}} failed some jobs of a batch ({{op}})           |
| `QueueJobExpiredError`     | 410    | `GoneError`                 | A job of the {{name}} queue is past its deadline ({{deadline}})                |
| `QueueJobInvalidError`     | 422    | `UnprocessableContentError` | A job of the {{name}} queue cannot be read ({{reason}})                        |
| `QueueJobRejectedError`    | 400    | `BadRequestError`           | Queue connection {{connection}} refused jobs as they were sent ({{op}})        |
| `QueueQuotaError`          | 429    | `TooManyRequestsError`      | Queue connection {{connection}} refused the call: a limit was reached ({{op}}) |
| `QueueTimeoutError`        | 504    | `GatewayTimeoutError`       | Queue connection {{connection}} did not finish the call in time ({{op}})       |
| `QueueTryFailedError`      | 500    | `BaseError`                 | {{reason}}                                                                     |
| `QueueUnavailableError`    | 503    | `ServiceUnavailableError`   | Queue connection {{connection}} is unavailable ({{op}})                        |
| `QueueWorkerStoppedError`  | 503    | `ServiceUnavailableError`   | The worker of the {{name}} queue on the {{connection}} connection stopped      |

Only `QueueUnavailableError` marks an optional connection down. Refused credentials or grants
(`QueueAuthenticationError`, 500), a call the server throttled or a quota it reached (`QueueQuotaError`, 429), a call that timed out (`QueueTimeoutError`, 504), jobs the server refused as they were sent (`QueueJobRejectedError`, 400) and jobs of a batch it failed on its side (`QueueBatchError`, 500) fail that call only; each driver maps its library's errors to them (`errorClassOf`). An error of another area's connection a driver runs on (the database of pg-boss: `SqlUnavailableError`, `SqlTimeoutError`, `SqlQuotaError`, `SqlAuthenticationError`) becomes the queue's class, which names the queue connection and keeps that error as its cause, so a closed port of the queue's database reads `Queue connection main is unavailable (connect)`, never `SQL database main ...` (queue-t288). A received job that cannot be read as it is (a `data-version` that is not a positive integer) fails for good with `QueueJobInvalidError` (422), its reason in `listFailed`, and never reaches the handler (queue-t126, queue-t249).

### Connection scope

`connectionScope` of the options (`QueueOptions`, a `QueueConnectionScope`) says how long the client
lives: `process` (the default) opens it once (at bootstrap when the connection is eager or a worker
takes jobs from it, else on its first add) and shares it with every call until shutdown, so `native`
is one object for the process. `request` is for runtimes that forbid reusing a socket across
requests (Cloudflare Workers): one client per request, so `native` belongs to the request that reads
it and is never kept in a field or across requests. `queue.connectionScope` tells the scope, once
the config is loaded for a connection that reads its config.

- It is given in code only (`.configure({ connectionScope })`): no driver config reads it, since it
  follows the runtime, not the deployment.
- Every driver runs `process` only today (`QueueAws`, `QueueBullmq`, `QueuePgboss`, `QueueQstash`
  and `QueueMemory`). `request` on one is the developer error `leyyo.queue.unsupported-scope`, never
  ignored: at `.attach()` for options in code, or at start when a driver turns the values of its
  config into options that ask for it (queue-t247). A driver that runs per request adds `request` to its
  `connectionScopes`.
- The scope does not change when a connection opens: a `process` connection without a pulling worker
  is still left for its first add unless it is eager.
- A connection of the `request` scope never opens at start, also on a driver that opens at start by
  default (`QueueMemory`): `eager: true` in its options, or
  `QUEUE_{DRIVER}_EAGER` in its driver's config, is the developer error `leyyo.queue.eager-request`,
  at `.attach()` for options in code or at start for a config, and `QUEUE_EAGER=true` fails the
  start with it too while such a connection is attached (queue-t248).
- A worker that takes its jobs from the connection (pull, the default) is refused on a connection of
  the `request` scope: the start fails with the developer error `leyyo.queue.request-inbound`, for a
  held or a lazy worker too. A worker holds its consumer open for the life of the process, while a
  client of that scope closes with its request. Pushed workers (`workers.useMode('push')`) take
  nothing from the connection and are allowed, and so is a class without a worker method, so a
  connection of the `request` scope adds jobs, and runs them only when a platform pushes them.
- A direct `queue.process(...)` in pull mode (the default) on a connection of the `request` scope
  throws the same developer error, `leyyo.queue.request-inbound`, for the same reason; a worker with
  `mode: 'push'` (its jobs handed in with `Processor.deliver(...)`) is allowed.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                                 | Message                                                                                                                                                                                           |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `leyyo.queue.ambiguous-share`        | Several connections have the parameters of this queue connection                                                                                                                                  |
| `leyyo.queue.debounce-with-throttle` | A key is either throttled or debounced                                                                                                                                                            |
| `leyyo.queue.debounce-without-key`   | A debounce needs a key                                                                                                                                                                            |
| `leyyo.queue.delay-too-long`         | The \<tech> driver keeps a job waiting at most \<max> ms                                                                                                                                          |
| `leyyo.queue.duplicate-name`         | A queue connection of this name is already attached                                                                                                                                               |
| `leyyo.queue.duplicate-queue`        | \<name> is run by both \<other> and \<target>                                                                                                                                                     |
| `leyyo.queue.duplicate-worker`       | The lazy worker \<fqn> is declared twice / The worker \<record.fqn> is marked @Lazy() and declared with workers.lazy as well                                                                      |
| `leyyo.queue.eager-request`          | \<driver> (\<name>) opens a client per request, so it cannot open at start                                                                                                                        |
| `leyyo.queue.invalid-data-version`   | A data version is a positive integer                                                                                                                                                              |
| `leyyo.queue.invalid-flow`           | Invalid flow: \<reason>                                                                                                                                                                           |
| `leyyo.queue.invalid-name`           | A queue connection name is kebab-case                                                                                                                                                             |
| `leyyo.queue.invalid-options`        | A job id is a non-empty string / ids are a list of at most 1000 job ids / concurrency is a positive integer / 12 more                                                                             |
| `leyyo.queue.invalid-progress`       | A progress is from 0 to 100                                                                                                                                                                       |
| `leyyo.queue.invalid-queue`          | A queue is \<domain>.\<command> in kebab-case                                                                                                                                                     |
| `leyyo.queue.invalid-worker`         | Invalid FQN of a lazy worker: \<worker>                                                                                                                                                           |
| `leyyo.queue.lazy-after-start`       | The lazy worker \<fqn> is declared after the workers were prepared                                                                                                                                |
| `leyyo.queue.lazy-declared-twice`    | The lazy worker \<fqn> declares \<…> on its class too                                                                                                                                             |
| `leyyo.queue.lazy-load-failed`       | The lazy worker \<worker> could not be loaded                                                                                                                                                     |
| `leyyo.queue.lazy-not-a-worker`      | The lazy worker \<fqn> is not a class of @Worker / The isolated worker \<fqn> is not a class of @Worker                                                                                           |
| `leyyo.queue.lazy-queues-mismatch`   | The class of the lazy worker \<fqn> runs no \<name> / The queues of the lazy worker \<fqn> differ from the @OnJob methods of its class / The class of the isolated worker \<fqn> runs no \<queue> |
| `leyyo.queue.lazy-without-unit`      | The lazy worker \<worker> is the entry of no unit                                                                                                                                                 |
| `leyyo.queue.missing-options`        | A queue setup needs .configure(...) before .attach()                                                                                                                                              |
| `leyyo.queue.no-cancel`              | The \<tech> driver cannot take a job out of its queue                                                                                                                                             |
| `leyyo.queue.no-debounce`            | The \<tech> driver has no debounce of a key                                                                                                                                                       |
| `leyyo.queue.no-enqueue`             | @Dispatcher \<cls.name> has no @Enqueue methods                                                                                                                                                   |
| `leyyo.queue.no-failed-jobs`         | The \<tech> driver cannot list failed jobs                                                                                                                                                        |
| `leyyo.queue.no-flows`               | The \<tech> driver has no flows                                                                                                                                                                   |
| `leyyo.queue.no-groups`              | The \<tech> driver has no job groups                                                                                                                                                              |
| `leyyo.queue.no-job-state`           | The \<tech> driver cannot tell where a job is                                                                                                                                                     |
| `leyyo.queue.no-key-windows`         | The \<tech> driver has no throttle of a key                                                                                                                                                       |
| `leyyo.queue.no-priority`            | The \<tech> driver takes jobs in the order they come                                                                                                                                              |
| `leyyo.queue.no-progress`            | The \<tech> driver keeps no progress                                                                                                                                                              |
| `leyyo.queue.no-push-worker`         | No worker runs the jobs of \<name>                                                                                                                                                                |
| `leyyo.queue.no-queues`              | workers.lazy takes at least one queue / The record of the lazy worker \<record.fqn> has no queue                                                                                                  |
| `leyyo.queue.no-rate-limit`          | The \<tech> driver has no rate limit                                                                                                                                                              |
| `leyyo.queue.no-unique-key`          | The \<tech> driver keeps no unique keys                                                                                                                                                           |
| `leyyo.queue.not-a-dispatcher`       | An @Enqueue method runs only in a @Dispatcher class                                                                                                                                               |
| `leyyo.queue.not-found`              | No queue connection of this name                                                                                                                                                                  |
| `leyyo.queue.not-open`               | The \<tech> queue works once it is connected                                                                                                                                                      |
| `leyyo.queue.not-push`               | The worker takes its jobs from the queue itself                                                                                                                                                   |
| `leyyo.queue.outbox-isolated`        | An isolated worker adds no job in a transaction                                                                                                                                                   |
| `leyyo.queue.relayed-connection`     | The queue connection \<name> is open only on the main thread, so \<call> cannot run in an isolated worker                                                                                         |
| `leyyo.queue.request-inbound`        | \<driver> (\<name>) opens a client per request, so process cannot pull on it / The worker \<name> takes its messages on \<connection>, which opens a client per request                           |
| `leyyo.queue.reserved-header`        | The connection writes this header                                                                                                                                                                 |
| `leyyo.queue.unsupported-scope`      | \<driver> (\<name>) does not run with the connection scope \<scope>                                                                                                                               |

## Literals

| Type                   | List                        | Values                                                |
| ---------------------- | --------------------------- | ----------------------------------------------------- |
| `DeliveryMode`         | `DeliveryModeItems`         | `pull`, `push`                                        |
| `JobState`             | `JobStateItems`             | `waiting`, `delayed`, `active`, `completed`, `failed` |
| `QueueConnectionScope` | `QueueConnectionScopeItems` | `process`, `request`                                  |
| `WorkerStatus`         | `WorkerStatusItems`         | `running`, `starting`, `paused`, `down`               |

<!-- lists:end -->
