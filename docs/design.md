# Design

Job queues of the Leyyo platform: pg-boss, BullMQ, Amazon SQS and Upstash QStash, in the same shape
as the other leyyo data-source repos (`dsr`): a named connection set up with `.configure(...)`,
opened at bootstrap when a worker takes jobs from it (or it is eager), else on its first add,
closed by the lifecycle, in a pool and in DI, with a health check, metrics and mapped errors. The
READMEs keep the reference of each package; this file gathers the reasons.

## 1. Goals

- Work taken by one worker of all the instances of a service: sending a mail, resizing an image,
  building a report. A failed job is tried again with a wait until its tries are used up, then
  stays `failed` in the queue, where it can be read. Jobs may wait (`delayMs`), go before others
  (`priority`) and report their progress.
- An event several services react to goes through a broker (leyyo/broker-mono); a signal every
  instance must see and that may be lost through pub/sub (leyyo/pubsub-mono). Repeating jobs belong
  to leyyo/scheduler-mono, long waits to leyyo/delayed-mono.
- One API over every driver: a service with PostgreSQL gets a job queue with no new server, and a
  switch of driver changes the setup, not the producers and the workers.
- Every job runs in an `event` context with the correlation id of the call that added it.

## 2. Packages

| Folder              | Package               | Class         | Library                                            |
| ------------------- | --------------------- | ------------- | -------------------------------------------------- |
| `workspaces/base`   | `@leyyo/queue`        | `QueueBase`   | none                                               |
| `workspaces/pgboss` | `@leyyo/queue-pgboss` | `QueuePgboss` | `pg-boss`, on a database of `@leyyo/sql-postgres`  |
| `workspaces/bullmq` | `@leyyo/queue-bullmq` | `QueueBullmq` | `bullmq`, on the ioredis of `@leyyo/cache-ioredis` |
| `workspaces/aws`    | `@leyyo/queue-aws`    | `QueueAws`    | `@aws-sdk/client-sqs`                              |
| `workspaces/qstash` | `@leyyo/queue-qstash` | `QueueQstash` | QStash's HTTP API (no SDK), `@leyyo/server`        |

- `@leyyo/core` is a peer dependency of every package; `@leyyo/queue` of every driver.
- A driver loads its library with `await import(...)` when the connection opens, and re-exports it
  only from its `/sdk` entry (`@leyyo/queue-bullmq/sdk`, `@leyyo/queue-pgboss/sdk`,
  `@leyyo/queue-aws/sdk`), never from its main entry (`dsr.3.8`).
- BullMQ and pg-boss build on `@leyyo/cache-ioredis` and `@leyyo/sql-postgres` (`dsr.5`): their
  configs extend the root's under their own prefix with a `fallback` (secrets excepted), and
  `QueueBase.shareOf` finds an attached root connection with the same parameters to share, so
  nothing is configured twice; `eager` says when a connection opens, not to what, so it is left out
  of the comparison and a root that opens at bootstrap is shared too. BullMQ takes ioredis as a peer, so the process keeps one copy of it.
- There is no `queue-contracts` and no `queue-types`.
- `@leyyo/queue/testing` holds `QueueMemory`, `@leyyo/queue-testing` the shared `queueSuite`,
  so `/testing` loads without Vitest.

## 3. Lifecycle

- `.attach()` adds the connection to the pool (`queues.get(name)`, `main` by default; a setup left
  without it is attached at the start). `QueueHost` resolves the options of every connection at
  bootstrap, calls `workers.prepare()` before any connection opens, opens the connections, starts
  the workers, and stops them before it closes the connections at shutdown.
- **Lazy open.** A connection a `pull` worker takes jobs from opens at bootstrap; any other (one
  that only adds jobs, or whose workers are pushed) opens on its first add or other call, and
  concurrent first calls share one open. Its driver loads its library then, so a process that never
  adds a job never loads it. A wrong secret, which only the server can refuse, shows on the first
  add.
- **Eager.** `eager` of the options, `QUEUE_{DRIVER}_EAGER` or `QUEUE_EAGER` opens it at bootstrap;
  the area key (`QueueConfig`) wins.
- **The memory default.** `static defaultEager` is `false` on `QueueBase` and `true` on
  `QueueMemory`, which loads no library and opens nothing real, so a test finds it open right after
  the start and the contract suite runs on it so. `eager: false` or `QUEUE_EAGER=false` leaves it
  for its first use. `native` throws `leyyo.queue.not-open` while a connection is not open, on every
  driver and `QueueMemory` alike.
- **Workers held.** `listeners: false` (`QUEUE_{DRIVER}_LISTENERS=off`, `QUEUE_LISTENERS=off`, which
  wins) compiles the workers at bootstrap but does not start them and does not open their
  connection; `workers.start(connection?)` starts them later, `workers.held()` lists them. Their
  jobs wait in the queue meanwhile.
- **Attached late.** A connection attached after the host's bootstrap hook (in a later bootstrap
  hook, a ready hook, or while the application runs) joins as it is attached: `connections`, its
  health check, its config, its workers and dispatchers, the open of an eager one; `connectLate`
  (at `ready` and `verify`) fails the start on a failure of it (decision 24).
- In a task of `leyyo run` the dispatchers are declared but no worker starts.
- `static direction` is `mixed`; a pulling worker on an `outbound` driver stops the start with
  `leyyo.core.connections.inbound-on-outbound`, also when it is held back.
- A required connection whose first open fails gives that call the error, and the next call tries
  again; an optional one (`.optional()`) is marked down, fails its calls at once and is opened again
  in the background; its workers start once it is back.
  The workers come back through `ConnectionSpec.restore` of `@leyyo/core` (common-1590, 2026-12-02): the
  core runs the host's restore each time the connection is back, by a background try or by an
  operation's success, and runs it again with backoff while it fails, whatever the error; before,
  the probe mounted them and one error other than a 503 dropped them for good while the health
  check said `UP` (review 2: 10a-01, 10b-02, 10c-01, 10d-03). The check is `DOWN` while one waits
  (`waiting`, `connection: 'restoring'`); a developer error is dropped and logged.
- Drivers implement `open` and `disconnect`, never `connect` or `close`. The close of the driver is
  bounded by `callTimeoutMs` (`0`: no limit), so a half-open socket never holds the shutdown. A
  plain `close()` waits for the running jobs, each at most its `jobGraceMs` after its signal is
  aborted. Under the lifecycle's shutdown the host reserves separate budgets for stopping the
  mounted workers and closing the connections, and each connection divides its budget between
  stopping its wire workers and disconnecting. A timeout ends the caller's wait; the driver owns
  any transport still open.
- The fields that name, reach or authenticate the server, or say where it keeps the jobs or whom it
  trusts (region, endpoint, key prefix, schema, `isBaggageTrusted`, the root's connection fields)
  are `@Sealed()` (`dsr.9.1`); the tuning ones (retries and their waits, job timeouts, locks,
  polling) are not.

## 4. Queues and jobs

- Queue names are `<domain>.<command>`, kebab-case, imperative like the command topics of `nam.9.5`
  (`emails.send-welcome`); no version in the name (`dataVersion` travels in a header).
- A queue has one worker method per process.
- The base owns the meaning of the options; a driver maps them to its library: tries are
  `retries + 1`, the wait doubles with `isBackoff`, a higher `priority` (0 to `MAX_PRIORITY`) is
  taken first, a `ValidationError` or data that is not JSON fails a job at once.
- A unique `key` means one thing everywhere: while a job with the key is not finished, an add adds
  nothing and answers that job's id. A throttle (`throttleMs`) and a debounce (`debounceMs`) are
  kinds of the key with a meaning of their own, owned by the base too.
- A driver says what its system cannot do (`hasPriority`, `hasProgress`, `hasJobState`,
  `hasUniqueKey`, `hasKeyWindows`, `hasDebounce`, `hasGroups`, `hasRateLimit`, `hasFailedJobs`,
  `hasFlows`, `hasCancel`), and the base refuses a call that asks for it with a developer error, so
  a switch of driver fails loudly where the code relies on a missing feature instead of quietly
  losing priorities or groups. The flags are on the connection, so a shared library can check them.
- A driver says its longest delay (`maxDelayMs`; SQS 900000, none on BullMQ and pg-boss); the base
  refuses a longer `delayMs` or `debounceMs` (`leyyo.queue.delay-too-long`) and never shortens it,
  since a job that should wait a day and runs after 15 minutes is a bug no test sees. The queue has
  no `runAt`.
- `cancel(queue, id)` (2026-11-27) removes a job that has not started; a running job finishes, and
  a job of a flow is left, since its dependents would wait for ever. A driver removes it so that a
  worker that takes the job meanwhile wins.
- Delivery is at least once on every driver: a job whose worker died, stalled or ran past the
  system's limit is run again, so a handler must be safe to run twice.
- A failed job keeps only the FQN of its error class (the `reason` of `listFailed`), never the
  handler's message or stack, which may hold the job's data.
- A job that is not JSON is logged with its size and the error's name, never the parse error's
  text, which quotes the payload. A bad `data-version` fails the job for good
  (`QueueJobInvalidError`).
- A deadline of a job (2026-12-19, server-441): `deadline` of `add`, a time given per job, is
  written by the base into the `Deadline` header (`callDeadline.toMessage` of `@leyyo/core`, ISO
  8601 in UTC) where it writes the other headers, so every driver carries it as it carries those,
  and read by the base where it starts the job's context (`callDeadline.fromMessage`), before the
  event of the job is claimed. A job taken after it is not run: it fails for good
  (`QueueJobExpiredError`, 410) through the path of a failure no try fixes, so it ends `failed` in
  the queue with its reason, as a bad `data-version` does, and a pushed job answers a final
  outcome. It is never the deadline of the call that adds the job, and `Request-Timeout` is not
  written to jobs: read at delivery, a time left would grow by the time the job waited.
- The baggage fields are taken only when the connection trusts it (`isBaggageTrusted`, else
  `PROPAGATION_TRUSTED_KINDS`), since whoever can add a job could set them otherwise.
- Push delivery (2026-11-27): where a platform hands the jobs over instead of being polled,
  `workers.deliver(queue, jobs)` runs them through the same path and answers a `JobOutcome` each.
  The platform keeps the retries, so the queue needs no `single-try` mode as the broker does.

## 5. Running a job

- One try takes at most `jobTimeoutMs` (15 minutes). Past it the try's signal is aborted with
  `HandlerTimeoutError` and the worker keeps the job (its lock, its visibility) up to `jobGraceMs`
  (5 % of the timeout, at least 1 s). A handler that has not ended then keeps its slot of the
  worker's `concurrency` until it ends, so the pod never runs more jobs than its concurrency, and
  every driver keeps the job until then, so it never runs twice at once. A promise cannot be
  cancelled, so a handler must honour its signal and stay idempotent.
- A stop of a worker or of its connection aborts the signal of its running jobs with
  `QueueWorkerStoppedError` (503), so a shutdown does not wait out their timeout; it waits for each
  at most `jobGraceMs`, and a job still running fails its try and is tried again while tries are
  left. A pause of the hub aborts nothing: the worker stops after its running jobs.
- The outgoing calls of a handler have a signal of their own (the user's decision, 2026-12-25): the
  base gives it to `callSignal` of `@leyyo/core`, and an `@OnJob` method's `ctx.signal` follows it. It
  aborts at the timeout and for a lost lease with the error of `job.signal`, never because the worker
  stops, since a deploy must not cut a payment in flight. A driver whose forced stop aborts its leases
  (BullMQ, pg-boss) says so with `isLeaseStopped`. After a stop the base keeps the signal until the
  handler ended, so the job's time and its lease still end the calls (queue-t375 to queue-t381).
- A handler that stops its own worker or closes its own connection does not wait for itself; the
  base knows it from an `AsyncLocalStorage`.
- Fencing (2026-11-16): a driver that cannot keep the lease of a job (BullMQ's lock, SQS's
  visibility, pg-boss's claim) aborts the handler's signal and fails the try back, so it never runs
  next to the worker that has it now. The one that lost it settles nothing: BullMQ checks its lock
  and pg-boss its attempt; SQS checks nothing for a standard queue, so its driver leaves a failed try alone
  (queue-t369, 2026-12-25). A handler that blocks the process past the visibility would then never be
  settled and block its worker again and again, so a job that had failed for good is failed when it comes
  again, before it runs: by the memory of the process that saw the failure, elsewhere by the number of
  receives, with 3 to spare for receives that ran nothing (queue-t371 to queue-t373).

## 6. Errors

- One class per kind: `QueueUnavailableError` (503, the only one that marks the connection down),
  `QueueQuotaError` (429), `QueueTimeoutError` (504), `QueueAuthenticationError` (500),
  `QueueWorkerStoppedError` (503), `QueueJobInvalidError`, `QueueJobExpiredError` (410), and SQS's `QueueJobRejectedError` (400)
  and `QueueBatchError` (500). Each driver maps its library's errors in `errorClassOf`.
  A failed open is mapped the same way, also when another area's connection opens below it: Redis
  under BullMQ, the database of pg-boss (queue-t385, queue-t386).
- `callTimeoutMs` (120000, `0` off) bounds every call (`dsr.10.3`); a call past it fails with
  `QueueTimeoutError` and leaves the connection up.
- Developer error keys are plain string literals (`err.2.4`): one `new DeveloperError('...')` per
  key, also for a family of keys.
- Per-queue caches are bounded (`maxQueues`, 1000, `prd.6.1`); an evicted BullMQ queue is closed.

## 7. Health and metrics

- `QueueHost` gives every connection a non-critical check, `queue-<name>`, through `healthChecks` of
  `@leyyo/core`; `queueMetrics` creates its metrics through `metricFactory` at their first use.
  `@leyyo/app-infra` plugs into these contracts; the package never imports it, not even in its
  tests.
- A connection left for its first add is `UP` with `{ connection: 'idle' }` until it opens; held
  workers are listed under `held`, never `DOWN`.
- Once open, `ping` asks one cheap question that reads and writes no job: BullMQ a Redis `PING`,
  pg-boss `SELECT 1`, SQS one page of `ListQueues`.
- An open ends when its caller aborts (2026-12-25): the host hands the signal of `connections` to
  `connect(signal)`, which races the driver's open with it and aborts that one too. Without it a
  hung open held back every later one. The open that runs out of `callTimeoutMs` is aborted too
  (queue-mono-base-1), so one swallowed packet no longer blocks the connection for good.
- Past the ping the check lists the workers of the pod (2026-11-26). A `down` worker makes the check
  `DOWN`, so the service turns `DEGRADED`; a paused one is not down. The jobs waiting are read only
  where the driver reads them in one cheap call (BullMQ), and are never a failure of the check.
- Metrics: `queue_jobs_added_total`, `queue_jobs_processed_total{result}`,
  `queue_job_duration_seconds` (one try), `queue_jobs_waiting`, `queue_jobs_duplicate_total`,
  `queue_jobs_expired_total` (a job past its deadline; no try).
- Tracing (2026-11-27, broker-329): with a tracer plugged into the core (`@leyyo/app-otel`), each
  try of a job runs in a span `process <queue>`, a child of the job's `traceparent`, set in the base
  around the handler as in leyyo/broker-mono, so the handler's span is its child, the lines after
  it carry the trace, and every driver gets it without code of its own.

## 8. Hooks

- `queues.hook(...)` adds to the `HookSet<QueueHook>`; the base's `connect()` sends `opened` the
  first time the connection is open, `close()` sends `closed`. A driver that shares another area's
  connection calls `markShared(area, name)`, so `opened` names it in `sharedWith`.
- A connection's own hooks (`.hook(...)` of `QueueSetup`) go into a `HookSet` handed to the
  connection after the factory, so drivers need no code for it.
- `QueueHook` is a `MessagingHook`: workers are readers, producers writers; the endpoints, the
  queue policies and the pauses of the hub follow `docs/hooks.md` of leyyo/common-mono.
- Endpoints for a late hook (2026-12-23, `@leyyo/core` 2.0.271; the agent's own decisions): the
  core keeps no endpoint while no hook takes it, so the pool gives it a source
  (`messagingHookTool.registerSource(queueHooks, ...)` in `src/pool.ts`), read once when a hook of
  the area comes. It reads what the connections keep anyway, with the inputs `declared` got:
  `$leyyo.endpoints()` of every attached connection (`queues.$leyyo.attached()`, which attaches
  no leftover setup) gives the endpoint of each living worker (`QueueReader.endpoint`) and its
  declared writers.
  - The base kept no declared writer before: `declare` only told the hooks. `declare` keeps its queues in a map of its own, apart from the bounded cache of writer
    markers, so writing to more than `maxQueues` other queues never drops a declared one (until
    2026-12-24 it was marked in that cache and lost with it). The map keeps at most 10,000, as
    the endpoint memory of core. (queue-t352)
  - A closed connection gives nothing (`_queueIsClosed`, set by `close`, cleared by the next
    open); opened again it gives its declared writers again, as a broker does (queue-t349). The
    cache is not cleared at a close.
  - A connection never attached to the pool is not read, nor the stub of an isolated worker.

## 9. Testing

- Every driver runs `queueSuite` against a real server when its own keys are set (`dsr.7.1`). A run
  keeps its keys under a prefix (BullMQ), its tables in a schema (pg-boss) or its queues under a
  prefix (SQS) of its own and removes them at the end, so a shared server is fine.
- The contract of every data-source area runs from `dataSourceContractSuite` of `@leyyo/test/vitest`
  through the memory queue.
- `QueueMemory` is a test helper: only tests import `/testing`. While developing, the application
  runs on a driver against a local server, as it will in production.

## 10. Drivers

- **pg-boss** (the default): jobs in PostgreSQL, which keeps them, through the pool of
  `@leyyo/sql-postgres`. A unique `key` needs an `exclusive` queue (pg-boss's `singletonKey`); a
  queue that exists with another policy is refused, since pg-boss cannot change it. Adding sends
  `NOTIFY leyyo_queue`, so a worker wakes as soon as a job is added by any process instead of
  waiting for its next poll; listening never fails the open. A running job is taken as lost a
  minute after `jobTimeoutMs` and `jobGraceMs`, so pg-boss never gives a try the base still waits
  for to another worker. `cancel` deletes a `created` or `retry` row in one statement; pg-boss's own
  `cancel` would cancel a running job too and leave it among the failed ones.
- **BullMQ**: jobs in Redis, on a Redis kept for it with persistence (AOF), never the cache Redis,
  which runs without a disk and loses everything when it restarts (`cas.1.3`). Every queue name is
  hash-tagged (`{orders.send}`), so the keys of a queue are in one slot, as its Lua scripts need,
  and the queues spread over the shards of a Redis Cluster; moving to a cluster needs no
  migration. A proxy is not supported: BullMQ needs `MULTI` and Lua scripts over several keys. A
  worker's own connection has no command timeout, since BullMQ waits there with blocking reads; on
  a Redis Cluster its connection is a copy of the shared cluster, given the timeouts as unset,
  since the copy would take them back otherwise (2026-11-27, queue-233).
  Finished jobs are kept a day (completed) and 7 days (failed), so `listFailed` finds a failed job
  for a week without Redis growing for ever. BullMQ runs a lower priority number first, so a Leyyo
  priority `p` is sent as `MAX_PRIORITY + 1 - p`.
- **SQS**: the queue of services on AWS (events on AWS belong to leyyo/broker-mono). Standard
  queues; the tries and waits travel in the message, since SQS keeps no options per message. A job
  that fails for good goes to `<name>--failed`, kept 14 days, the most SQS keeps. Jobs are sent in
  batches of 10; a partial failure carries the ids sent, so a caller adds only the rest. SQS has no
  priorities, progress, unique keys, debounce, job states or cancel, and delays of at most 15
  minutes. `fifoQueues` makes chosen queues FIFO. Every call carries an abort signal of
  `callTimeoutMs` (queue-mono-aws-1, 2026-12-25): the SDK's pool has 50 sockets and no limit of its
  own, so calls that were only given up kept them. A failed delete is tried again while the
  heartbeat hides the message, so a job that ran is not run twice for a blip.
- **QStash** (the user, 2026-11-18): the queue of services without a server of their own
  (serverless, edge). QStash pushes each job to a route the driver adds to `@leyyo/server`, checked
  by its signature; the answer tells QStash to keep, retry or drop the job. QStash's own queues
  (`/v2/enqueue`) are not used: their parallelism is set by the publisher, which does not know the
  worker's `concurrency`, and the local server delivers none of their jobs. A delivery without a
  worker is answered 503 with a `Retry-After` of a minute or more (queue-mono-qstash-4,
  2026-12-25): every answer but a 2xx uses up a try, so a pause can only be stretched, not made free.

## 11. Decisions

1. **Queues are a data-source area** (`dsr`, `prv.6.1`): named connections, several side by side.
2. **pg-boss is the default**: most services already have PostgreSQL, so a queue needs no new
   server. BullMQ needs a Redis that keeps its data, never the cache Redis.
3. **Build on the cache and the SQL drivers** (`dsr.5`): one config, one connection, one copy of
   ioredis.
4. **The base owns the meaning of every option**: a driver maps it, so a `key`, a priority or a
   retry means the same on every driver, and `queueSuite` checks it.
5. **Capability flags, not silent no-ops** (2026-11-13): a feature a driver lacks is refused, so a
   switch of driver fails where the code relies on it.
6. **One debounce on every driver** (2026-11-14): adds of a key within `debounceMs` collect into one
   job that runs once, `debounceMs` after the last add, with the last data; an add while it runs
   starts a new job, so a change made during a run is never lost. Not with `throttleMs` (Laravel
   refuses debounce with `ShouldBeUnique` for the same reason) nor `delayMs`. Not the libraries'
   own: pg-boss `sendDebounced` puts jobs into clock slots and neither replaces the data nor moves
   the wait. BullMQ frees the key up to 100 ms before the job is due, since a ttl to the end would
   drop an add in the moment the job is taken; `keepLastIfActive` was tried and answers the running
   job's id and drops the adds while a due job waits for a busy worker. pg-boss's `upsert` runs only
   on a `standard` queue, since an `exclusive` one holds the key while its job runs. No longest
   wait: BullMQ has no equivalent.
7. **Groups on pg-boss** (2026-11-13): `group` and `groupConcurrency`, so one tenant cannot starve
   the others; BullMQ has groups only in its paid version.
8. **The longest delay is a driver's, never shortened** (the user, 2026-11-25): long waits belong to
   leyyo/delayed-mono; the queue has no `runAt`.
9. **Failed jobs keep the error's FQN only**: the message or the stack may hold the job's data.
10. **A timed-out job is held until its handler ends** (2026-11-15): it never runs twice at once and
    the pod never runs more jobs than its concurrency.
11. **Fencing of lost leases** (2026-11-16): a job whose lease is gone never runs next to the worker
    that has it now.
12. **A stop aborts running jobs** (2026-11-25, queue-7): a shutdown is as short as the handlers
    allow, and a job cut short is tried again while tries are left.
13. **Lazy open** (2026-11-27, broker-308, `dsr.3.8`): a connection without pulling workers opens on
    its first add, and its driver loads its library then, so a process that never adds a job never
    loads BullMQ, pg-boss or the AWS SDK; its config is still checked at start. `eager` and
    `QUEUE_EAGER` bring the start-time open back.
14. **The libraries only from `/sdk`** (2026-11-27): importing a driver loads none. This was
    breaking: a project that imported `bullmq`, `pgboss` or `sqs` from the main entry imports it
    from `/sdk`.
15. **The memory queue is eager by default** (2026-11-27, `defaultEager`): it loads nothing, so a
    test finds it open right after the start.
16. **Workers can be held back** (2026-11-27): one image runs web pods that only add jobs
    (`QUEUE_LISTENERS=off`) and worker pods that run them.
17. **Connection fields are sealed** (2026-11-14, `dsr.9.1`): a value pushed while running cannot
    swap the connection under the running workers; tuning fields stay open.
18. **The grace is 5 % of the timeout, at least 1 s** (2026-11-16, every messaging area): 10 % would
    push the broker's defaults past Kafka's poll interval of 300 s, and the areas share one rule.
19. **No repeating jobs and no more drivers**: cron and every-n jobs belong to
    leyyo/scheduler-mono. No driver is planned after QStash: Bee-Queue adds nothing BullMQ lacks,
    and Agenda needs MongoDB, which the platform does not run.
20. **A lazy worker starts at start** (2026-11-27, broker-309): `workers.lazy` defers only the
    class, through `lazyHost` of `@leyyo/core` as `listeners.lazy` of leyyo/broker-mono, not its
    workers, so the queues are taken from the start; the queues and options are therefore declared
    in `workers.lazy`, read without importing the class. A load that fails is a failed try like
    any other: a pulled job is tried again and then stays `failed`, a pushed one is answered as a
    failed try for the platform to deliver again, and the worker never stops. One `concurrency`
    holds for the whole class; retries stay per job.
21. **A `@Lazy()` worker keeps its declaration on its class** (2026-11-27, common-1475): its
    record, written by `leyyo extract` from the class (the arguments of `@OnJob` as written, which
    `@OnJob` keeps with `lazyRecords.keepArgs` so the loaded class compares alike), is read at
    start instead of the class, so the worker is declared once, where an eager one is, and its
    queues start like those of a `workers.lazy` one, each with the concurrency of its own `@OnJob`.
    A record that no longer fits its class is a warning, not a failure, and a job of a queue the
    class dropped fails its try, so it stays `failed` for a retry instead of being done unrun; a
    class with both a record and `workers.lazy` stops the start, since a queue has one worker.
22. **An isolated worker adds through the main thread** (2026-11-28, common-1463): in an isolated
    worker of `@leyyo/core` an add (`@Enqueue`, `add`, `addMany`, `addFlow`) goes to the main
    thread's connection of the same name through `isolated.relay` (`leyyo.queue.add`), which answers
    the ids, and `QueueHost` opens nothing there, so the worker adds as it would on the main thread.
    A connection of its own in the worker would cost its start on every run, add a client to the
    server per worker alive, and make a second copy of the headers, metrics and policies; the relay
    costs about 20 to 45 µs an add (`bench/relay.bench.ts` of the base, 2026-12-16) against the tens of milliseconds a worker costs anyway. The data
    crosses as the JSON the connection would send, not as a structured clone, which would drop the
    methods of a class (a `toJSON`). The calls are made on the main thread in the order of the
    worker, in the context of its call. An add the main thread began is not stopped by an abort of
    the worker's call, since it may already be on the wire. Since 2026-12-02 (common-1683) the
    calls on jobs are relayed too: `listFailed` (`leyyo.queue.list-failed`), `retryFailed`
    (`leyyo.queue.retry-failed`), `removeFailed` (`leyyo.queue.remove-failed`), `findJob`
    (`leyyo.queue.find-job`) and `cancel` (`leyyo.queue.cancel`) go to the main thread's
    connection of the same name, which checks them there (a page out of range corrected, a wrong
    id or queue refused, a driver without failed jobs or cancel refusing) and answers its result or
    its error, revived as its class. `queues.get(name)` in a worker answers a stub of the main
    thread's connection that opens nothing and relays these calls; a name the main thread has not
    attached fails with `leyyo.queue.not-found`, and what only an open connection does (`native`,
    `connect`, `ping`, `process`) is `leyyo.queue.relayed-connection`.
23. **A job past its deadline fails for good** (2026-12-19, server-441): it is not dropped as done,
    since a job that silently never ran cannot be told from one that did; `failed` keeps it where
    it can be read (`listFailed`, its reason `leyyo.queue.QueueJobExpiredError`), tried again by
    hand or removed, the queue's only place for a job it gives up on (there is no dead letter
    queue here). The deadline is a time, not a time left, and is given per job only: taking over
    the adding call's deadline would end every job with the request that added it. The job's
    `signal` is not aborted at the deadline: `jobTimeoutMs` ends a try, and a handler that wants to
    stop at the deadline passes `callDeadline.signal` on. To confirm by the user: `failed` as the
    end of an expired job.
24. **A connection attached after the host's bootstrap hook joins as it is attached** (2026-12-23,
    record-39; the agent's own decision, the messaging sibling of decision 28 of
    leyyo/broker-mono's `docs/design.md`, after the same fix in the record, SQL, cache, document
    and search hosts). Before, such a connection was never known to `connections`, had no health
    check, never opened when eager, and a `@Worker` or `@Dispatcher` class that named it stopped
    the start with `leyyo.queue.not-found` at the host's bootstrap hook, so attaching in an
    application's own hook needed `before: [QueueHost]`.
    - **The watch.** The pool tells the host of every attach through its own watch
      (`queues.$leyyo.watch`, the `createAttachWatch` of `@leyyo/core`; watched from the moment
      the host took its list until its shutdown hook, and put back by `queues.$testReset()`).
      Since 2026-12-23 the host uses the core's watch (`@leyyo/core` 2.0.269) instead of a copy of
      its own: the listeners, the late starts collected during the start and the loop that waits
      for them are the core's (`begin`, `late`, `settle`); what the host does with a late
      connection stayed here. In the same change the check of the named connections at `verify`
      is followed by a second wait: a setup left without `.attach()` that this check attaches
      was started and never waited for, so its failure was silent; it stops the start now
      (queue-t344), and a start that fails at `verify` waits for the late starts still running
      before it throws its first error. In the attach
      itself the host registers the connection with `connections` (not eager yet, since its config
      is not read) and its health check, so its first add opens it (`ensureOpen`, one shared open)
      whichever hook uses it first.
    - **The rest in the background**, one microtask later (`_joinLate`), after the code that
      attached it: the config read, `workers.prepareLate(name)`, `connections.start` (a pulling
      worker or `eager` opens it), `dispatchers.declare(container, name)`. The order is the one of
      bootstrap: the workers first, since they decide the open.
    - **`connectLate`**, a hook of `ready` and of `verify` (after every ready hook), waits for
      them and throws the first failure: a `ConfigLoadError`, the connection's own error of a
      failed open or a refused declaration (`leyyo.core.messaging.not-allowed`,
      `inbound-on-outbound`, `request-inbound`). The host has no method that runs the whole start
      outside a lifecycle (`connect` is its bootstrap hook), so a caller by hand runs `connect()`,
      `connectLate()` and `serve()`; without `connectLate`, `workers.mount` still refuses a worker
      left without a connection. After `verify` nothing waits: a failure is logged as an error
      (`A queue connection attached after the start failed`).
    - **Workers are compiled once, globally; only their assignment to a connection is per
      connection.** `workers.prepare` still compiles every worker class of the container at
      bootstrap (queues, the one-method-per-queue check, lazy records). What moved is the last
      step: a compiled class whose connection is not attached is kept (`workers.unattached()`)
      instead of refused, and `prepareLate(connection)` runs that step (the user of the
      connection, inbound or held back, the request-scope check) when the connection comes; the
      serve hook's `mount` starts it with the others. `dispatchers.declare` takes a connection
      name the same way, and the host declares connection by connection.
    - **A connection that never comes still stops the start**, with the same
      `leyyo.queue.not-found`: `connectLate` at `verify` asks the pool for every name in
      `workers.unattached()` and `dispatchers.connections(container)`, and `workers.mount` refuses
      to start anything while one is left. What changed is the stage: `verify` instead of
      `bootstrap`, so a ready hook runs before the refusal. Keeping the refusal at bootstrap would
      have made a late connection with decorated workers impossible, which is the case this item
      is about.
    - **The limit.** After `verify` no prepared worker is left, so a connection attached while the
      application runs joins without `@Worker` or `@Dispatcher` classes (it is opened, checked and
      closed; `process` and `add` work on it). Starting decorated workers for it would need the
      start to pass with workers that may never get a connection, which hides a typo in a
      connection name; not done. A lazy worker declared after the start stays refused
      (`leyyo.queue.lazy-after-start`).
    - **Shutdown.** The watch ends, `workers.stop()` stops every worker (late ones are in the same
      list) and every attached connection closes, late ones included; one attached after it is not
      opened.
    - **Unlike the broker:** a queue has no payload check, so nothing is told of the jobs of a
      late connection.
    - **Not done here:** the shared helper in `@leyyo/core` that record-39 names.

- **BullMQ on Redis Sentinel (cache-224, decided by proposal 2026-12-24).** Sentinel was named as
  supported without a run. It works through the queue's own `.native({ sentinels, name })`; a shared
  `CacheIoredis` on Sentinel is impossible, since sharing takes only connections without
  `.native(...)`. The worker's connection (`_blocking`) is made from the options of the queue's, so it
  keeps the sentinels, and so does BullMQ's `duplicate()`. No code was needed; queue-t350 runs a job
  over an ordered failover and a frozen primary, and the README has the numbers and the loss.
- **A BullMQ queue first used during an outage (2026-12-25).** BullMQ keeps the rejected first
  connect of a `Queue` and a `FlowProducer` for ever, so the driver forgets one whose connect failed
  and makes it anew at the next call.
- **A BullMQ worker started during an outage (queue-mono-bullmq-2, 2026-12-24).** The worker's
  connections copied `lazyConnect: true` of the queue's connection. BullMQ opens a lazy connection
  with `connect()`, whose promise fails with the first try, and keeps that failure for ever, although
  ioredis goes on and connects. They are not lazy now, on a cluster too, so BullMQ waits for `ready`.
  `process()` still does not wait for it: a worker started while Redis is away starts at once, as
  before. `isRunning` tells of a start that failed for good (queue-t355 to queue-t357).
