# Contributing

Leyyo monorepo of job queues (the leyyo `mon` rules). The base package `@leyyo/queue` lives in
`workspaces/base`; every driver is `@leyyo/queue-{role}` in `workspaces/{role}`. The root
`workspaces` field lists them in build order. The developer tools (version, commit, publish,
banner) come from the global leyyo CLI (`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.
`workspaces.md` lists the drivers planned; `docs/design.md` gathers the decisions and their reasons.

## Queue, broker or pub/sub

A job queue gives every job to one worker of all the instances of a service. A failed job is tried
again, with a wait, until its tries are used up; then it stays `failed` in the queue, where it can
be read. Jobs may wait for a time (`delayMs`) and go before others (`priority`), and a worker may
report its progress. It is for work: sending a mail, resizing an image, building a report. An event
that several services react to goes through a broker of leyyo/broker-mono; a signal every instance
must see, and that may be lost, goes through leyyo/pubsub-mono.

Repeating jobs are not here. Cron and every-n jobs belong to leyyo/scheduler-mono; a job that must
run in a queue on a schedule is added by a scheduler job (a queue plug of scheduler-mono, when one
is needed).

## Drivers

- pg-boss (`@leyyo/queue-pgboss`) is the default: its jobs are in PostgreSQL, which keeps them.
- Redis is a cache only (`cas.1.3`): it runs without a disk, and a restart loses everything in it.
  BullMQ (`@leyyo/queue-bullmq`) keeps its jobs in Redis, so it runs only on a Redis that is run
  for it on purpose, with persistence (AOF), never on the cache Redis.
- SQS (`@leyyo/queue-aws`) is the queue of services on AWS. Events on AWS (SNS + SQS) belong to
  leyyo/broker-mono.
- QStash (`@leyyo/queue-qstash`, the user, 2026-11-18) is the queue of services without a
  server of their own (serverless, edge): QStash pushes each job to a route the driver adds to
  `@leyyo/server` (`/leyyo/queue/qstash/:queue`), checked by its signature (`qstash` of
  `@leyyo/webhook-signature`); the answer of the route tells QStash to keep, retry or drop the job.
  It publishes without QStash's queues: the local server of `npx @upstash/qstash-cli dev` delivers
  no job of a queue (`/v2/enqueue`), and a queue's parallelism is set at the publisher, which does
  not know the worker's `concurrency`; the worker keeps its `concurrency` in the process instead.
- No more drivers are planned after QStash. Bee-Queue adds nothing BullMQ lacks; Agenda needs
  MongoDB, which the platform does not run.

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/queue` is a peer dependency of every driver, linked with `"*"` as a dev dependency.
- The library of a driver is installed by that driver only. A driver loads it with `await import(...)`
  when the connection opens (types with `import type`), so importing the driver loads no library,
  and re-exports it only from its `/sdk` entry (`@leyyo/queue-bullmq/sdk`, `@leyyo/queue-pgboss/sdk`,
  `@leyyo/queue-aws/sdk`), never from its main entry (`dsr.3.8`). A driver on a
  system another Leyyo package already connects to builds on that package instead, as a peer
  dependency: `queue-bullmq` on `@leyyo/cache-ioredis` (its ioredis, which BullMQ takes as a peer,
  loaded from `@leyyo/cache-ioredis/sdk` when the connection opens),
  `queue-pgboss` on `@leyyo/sql-postgres` (a database of its pool, which pg-boss runs its
  statements through).
- There is no `queue-contracts` and no `queue-types`.
- Inside this repository packages resolve to their source through the `@leyyo/queue-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Queue connections are data sources (the leyyo `dsr` rule), not providers (`prv.6.1`): a driver
  `Queue{Driver}` extends `QueueBase` and its setup `QueueSetup` (`.configure(...)`,
  `.native(...)`, `.attach()`); its config `Queue{Driver}Config` (`QUEUE_{DRIVER}_*`) is on
  demand. `.attach()` adds the connection to the pool (`queues.get(name)`, `main` by default), and
  `QueueHost` opens and closes them with the lifecycle: it resolves the options of every
  connection at bootstrap, opens those a pulling worker uses and the eager ones there (`dsr.3.8`:
  `eager` and `listeners` of the options, `QUEUE_{DRIVER}_EAGER` / `_LISTENERS`, and the area's
  `QUEUE_EAGER` / `QUEUE_LISTENERS` of `QueueConfig`, which win), and leaves any other for its
  first add. A driver's `static defaultEager` is `false` unless it opens nothing real:
  `QueueMemory` sets `true`, so it opens at bootstrap when nothing else decides, and the contract
  suite runs on it so.
- A connection attached after the host's bootstrap hook (record-39): the pool tells its watch
  (`queues.$leyyo.watch`, `createAttachWatch` of `@leyyo/core`), the host registers it with `connections` and its
  health check at once and runs the rest of bootstrap for it in the background (`_joinLate`:
  config, `workers.prepareLate`, `connections.start`, `dispatchers.declare(container, name)`);
  `connectLate` (`ready`, `verify`) waits for it and refuses the workers and dispatchers whose
  connection is still missing (`docs/design.md`, decision 24). Drivers need no code for it.
- The fields of a config that name, reach or authenticate the server, or say where it keeps the
  jobs or whom it trusts (region, endpoint, key prefix, schema, `isBaggageTrusted`, and the root's
  connection fields) are `@Sealed()` (`dsr.9.1`); the tuning ones (retries and their waits, job
  timeouts, locks, polling) are not. Each driver's setup test checks which.
- BullMQ and pg-boss build on `@leyyo/cache-ioredis` and `@leyyo/sql-postgres` (`dsr.5`): their
  configs extend the root's under their own prefix with a `fallback`, and `QueueBase.shareOf`
  finds an attached root connection with the same parameters to share; `eager` is no parameter
  (it says when a connection opens, not to what), so a root that opens at start is shared too.
- Queue names are `<domain>.<command>`, kebab-case segments, imperative like the command topics of
  `nam.9.5` (`emails.send-welcome`); no version in the name (`dataVersion` travels in a header).
- Every job runs in an `event` context (`ctx.9.3`): `messaging` holds the driver as `system`, the
  queue as `destination`, the job id as `messageId` and the try as `attempt`. The correlation id
  travels in `correlation-id`, the fields marked `propagate` in `baggage`, as in the broker; a
  worker reads the baggage only when the connection trusts it (`propagation.fromInbound`:
  the connection's own setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default); `isBaggageTrusted`). A job that is not JSON is logged with its size and the error's name, never the parse
  error's text, which quotes the payload.
- A failed job keeps only the FQN of its error class (the `reason` of `listFailed`), as the
  answers name it, or the class name for a class without one (`failedReasonOf` of the base), in
  every driver: never the handler's message or stack, which may hold the job's data.
- The base owns the meaning of the options; a driver maps them to its library: tries are
  `retries + 1`, the wait doubles with `isBackoff`, a higher `priority` (0 to `MAX_PRIORITY`) is
  taken first, a `ValidationError` or data that is not JSON fails a job at once.
- A unique `key` means one meaning everywhere: while a job with the key is not finished, adding
  another adds nothing and answers the id of that job. A driver maps it to its own feature
  (BullMQ simple deduplication, a pg-boss `exclusive` queue). A throttle (`throttleMs`) and a
  debounce (`debounceMs`) are kinds of the key with a meaning of their own, owned by the base too.
- A debounce (decided 2026-11-14) means one thing on every driver: adds of a key within
  `debounceMs` collect into one job, which runs once, `debounceMs` after the last add, with the
  data of the last add; an add while the job runs starts a new debounced job, so a change made
  during a run is never lost. Not with `throttleMs` (Laravel refuses debounce with
  `ShouldBeUnique` for the same reason) nor with `delayMs`. Not the libraries' own debounce:
  pg-boss `sendDebounced` puts jobs into clock slots and neither replaces the data nor moves the
  wait. BullMQ: deduplication `{ id, ttl, extend: true, replace: true }` with `delay: debounceMs`;
  `replace` puts a new job (new id) in place of the delayed one. The ttl ends up to 100 ms before
  the job is due, so an add once it is due or running finds the key free; a ttl to the end would
  drop an add in the moment the job is taken. `keepLastIfActive` was tried: it keeps the data of
  an add during a run, but answers the running job's id and holds the key while a due job waits
  for a busy worker, dropping the adds of that time. pg-boss: `upsert` by `singletonKey`
  (`match: 'newest'`) edits the data and the start of the job of the key that has not started
  (created or retry) or inserts one (its unique index `job_i13` keeps concurrent adds to one
  job), so the id stays; only on a `standard` queue, since an `exclusive` one holds the key
  while its job runs. No longest wait (lodash's `maxWait`): BullMQ has no equivalent.
- A driver says what it cannot do (`hasProgress`, `hasPriority`, `hasJobState`,
  `hasUniqueKey`, `hasCancel`), and the base
  refuses it when it is asked for; the shared suite checks such a driver on what its handlers see.
  It says its longest delay too (`maxDelayMs`, SQS 900000, the user 2026-11-25): the base refuses a
  longer `delayMs` or `debounceMs` (`leyyo.queue.delay-too-long`) and never shortens it; long waits
  belong to leyyo/delayed-mono, so the queue has no `runAt`.
- A deadline (`deadline` of `add`, server-441, 2026-12-19) is a time given per job, never the
  deadline of the adding call. The base writes it (`callDeadline.toMessage`, the `Deadline` header)
  in `_queueWire` and reads it (`callDeadline.fromMessage`) where a try starts, before the event of
  the job is claimed: a job past it is not run and fails for good (`QueueJobExpiredError`, counted
  in `queue_jobs_expired_total`, no try). A driver only carries the headers, as it does the others.
- `cancel(queue, id)` (2026-11-27) removes a job that has not started and answers whether it did; a
  job that runs finishes, a job that ended, an unknown id and a job of a flow are left (its
  dependents would wait forever). A driver removes it in a way a worker that takes the job
  meanwhile wins: BullMQ's remove refuses a locked job, pg-boss deletes only a `created` or
  `retry` row in one statement (its own `cancel` would cancel a running job).
- Push delivery (2026-11-27, `docs/edge.md` E10 of leyyo/common-mono): a worker of `mode: 'push'`
  starts no worker of the driver; `workers.deliver(queue, WireReceived[])` runs the jobs a platform
  hands over through the same `onJob` path (context, input, timeouts, fencing of the turn, metrics)
  and answers a `JobOutcome` each, which the platform settles. The platform keeps the retries, so
  queue needs no `single-try` mode as the broker does. `WireReceived` and `JobOutcome` are stable
  public contracts. broker-30 and pubsub-19 follow this shape.
- A lazy worker (`workers.lazy(entry, { queues, connection, concurrency })`, broker-309) is
  declared through `lazyHost` of `@leyyo/core` (`handler/lazy-host.ts`), as `listeners.lazy` of the
  broker is: its queues start at bootstrap (pulled or pushed), the class loads on the first job,
  and a failed load is a failed try (retries, then `failed`). A `@Worker` class stays eager.
  A `@Lazy() @Worker` class (common-1475) keeps its declaration on the class: `prepare` starts it
  from its record (`lazyRecords.of('worker')`, `{ options, methods: [{ member, args }] }`, the
  arguments of `@OnJob` as written, which `OnJob` keeps with `lazyRecords.keepArgs`) through the
  same path, each queue with the concurrency of its `@OnJob`, and compares the loaded class with
  it (`lazyRecords.verify` of `lazyRecords.hostDataOf`); a job of a recorded queue the class no
  longer runs fails its try (`lazy-queues-mismatch`). One loaded at start is mounted eagerly and
  compared there; a record that `workers.lazy` declares too stops the start.
- Private members of `Queue` start with `_queue`, so a driver's own private names never clash.
- `@Worker` / `@OnJob` and `@Dispatcher` / `@Enqueue` are stereotypes (`worker`, `dispatcher`),
  the queue side of the broker's `@Listener` and `@Producer`. A queue has one worker method per
  process.
- `QueueHost` registers a non-critical health check per connection (`queue-<name>`) through
  `healthChecks` of `@leyyo/core`, and `queueMetrics` creates its metrics through `metricFactory`
  at their first use (`inf.8`); `@leyyo/app-infra` plugs into these contracts when the application
  imports it. The package never depends on it or imports it, not even in its tests: they plug
  `testTool.infra()` of `@leyyo/core/testing` (`infra: true` of the contract suite).
- Hooks (`docs/hooks.md` of leyyo/common-mono): `queues.hook(...)` adds to the `HookSet<QueueHook>`
  of `src/hooks.ts`. The base's `connect()` calls the driver's `open()` and sends `opened` through
  `sourceHookTool` the first time it is open; `close()` calls the driver's `disconnect()` and sends
  `closed`. Drivers implement `open` and `disconnect`, never `connect` or `close`. A driver built on
  another area's connection calls `markShared(area, name)` in `open` when it shares an attached one
  (`dsr.5.5`), so `opened` names it in `sharedWith`. `queues.$testReset()` forgets the hooks too.
- Endpoints for a hook attached late (2026-12-23): `src/pool.ts` registers the area's source
  (`messagingHookTool.registerSource(queueHooks, ...)`), which reads `$leyyo.endpoints()` of the
  attached connections: the endpoints of the living workers and of the writers `declare` marked
  in the writers cache. A new place that calls `messagingHookTool.declared` must be readable
  there too, with the same input. Drivers need no code for it.
- A connection's own hooks (`.hook(...)` of `QueueSetup`, the one setup method that may repeat) go
  into a `HookSet` of that setup; it hands the set to the connection with `$leyyo.setHooks(...)` right
  after the factory, so drivers need no code for it, and the base passes it as `own` to
  `sourceHookTool`. The base never checks the area's `isEmpty` itself: the hooks of every data
  source (`sourceHooks` of core) or the connection's own may be there without the area's;
  `sourceHookTool` builds nothing when no hook would take the event. Tests that use `sourceHooks`
  reset it with `sourceHooks.$testReset()`.
- A handler may stop its own worker or close its own connection (`[n.12]` of `queueSuite`, last
  since it closes the suite's connection): the base knows from an `AsyncLocalStorage` which
  worker's handler calls, begins that worker's stop without waiting for it (a driver's stop waits
  for its running jobs) and logs a failure of it; until 2026-11-16 it waited for itself until
  `jobTimeoutMs`. A close from a handler also begins the driver's close of the connection without
  waiting for it (pg-boss's stop waits for its running jobs, so for that handler). A call from
  anywhere else still waits.
- Every package registers itself with `packageGuard` in `src/leyyo/guard.ts`, the first import of its
  `index.ts`.

## Rules shared by the messaging areas

broker, pubsub, queue and mqtt follow the same rules (decided 2026-11-16, audit wave 4); a change
to one of them is made in all four:

- Grace of a timed-out handler or job: 5 % of its timeout, at least 1 s, when not given
  (`jobGraceMs` here, `handlerGraceMs` elsewhere). 10 % would push the broker's defaults (4 tries
  of 60 s) past Kafka's poll interval of 300 s.
- Time limit of a call (`dsr.10.3`): `callTimeoutMs`, 120000 by default, `0` turns it off, a tuning
  field of every driver's config (`QUEUE_{DRIVER}_CALL_TIMEOUT_MS`). The base runs every call of
  a driver within it (`bounded`); past it the call fails with `QueueTimeoutError` (504), which
  never marks the connection down, and what the call makes later (a worker) is stopped.
- Fencing (2026-11-16): a driver whose server lends a message or a job for a while (a visibility,
  a lock, an ack deadline, a claim) and that cannot keep it (no extension worked for the lease
  less one interval, or the library says the lease is gone) aborts the `leaseLost` signal of the
  wire message; the base aborts the handler's signal with that reason, stops waiting like at the
  timeout and fails the try back without retrying it here, so it never runs next to the consumer
  that has it now. SQS (broker and queue), NATS `working()`, RabbitMQ (the channel of the
  message closed), BullMQ (`lockRenewalFailed`, or no `locksRenewed` in time) and the pg-boss
  claim do it; GCP, Service Bus and Kafka keep their leases inside the library; pub/sub and MQTT
  lend nothing.
- A close gives the driver's close of the connection `callTimeoutMs` too: past it the close is
  given up with one warning, so a half-open socket never holds the shutdown. A call a driver makes
  on its own, outside the base (a receive, a delete or a visibility change of an SQS loop), gets
  the same limit through its library's abort signal; a library without one is bounded by the base.
- Health check (`inf.8.2`, `inf.3.4`): `ping` asks the server one cheap question (`sendPing`) that
  reads and writes no job. The host probes a connection known to be down with
  `isConnected ? ping() : connect()`. Past the ping the check looks at the workers of the pod
  (2026-11-26, broker and queue): a worker that should take jobs and does not (it ended by itself,
  a resume failed) makes the check `DOWN` with the workers in its details, so the service turns
  `DEGRADED`; a paused one is not down. The jobs waiting are read only where the driver asks them
  in one cheap call, at the check, and set on a gauge; never a failure of the check. pubsub and
  mqtt check their readers too (2026-12-16; a subscription lost and not restored is down there),
  without a lag: they have no backlog to read.
- Pause and resume of readers: a worker is registered before it starts, so a pause or a close
  that comes while it starts reaches it; a resume that fails is logged, the worker stays paused
  and is tried again in the background with the waits of `retryDelayOf` until it runs, a pause
  holds it, it stops or the connection closes (2026-11-18), and the other workers still resume.
- A running handler on a stop, a close and a pause (2026-11-24): a stop of a reader (its
  `stop()`) or a close of the connection aborts the signal of every running handler of it with the
  area's 503 error, so a shutdown is as short as the handlers allow; the handler that asked for it
  (it stops its own reader or closes its own connection) keeps its signal and ends by itself. What
  follows is the area's own:
  - queue: `QueueWorkerStoppedError`; the stop waits for each handler at most `jobGraceMs`. One
    that ended by then answers as it ended; one still running fails its try, which is tried again
    while tries are left. A pause aborts nothing.
  - broker: `BrokerUnavailableError` (`op: 'stop'`), also on a pause, which stops the consumer. The
    try is not tried again in the process and never goes to the dead letters: it fails back to the
    driver and comes again. The stop waits for a handler that ignores its signal up to its timeout.
    The messages not begun are given back at once: the rest of a batch (SQS, Service Bus), a
    message waiting for a slot (NATS `nak`), the messages queued behind the one in hand (Pub/Sub
    `nack`).
  - pubsub: `PubsubUnavailableError` (`op: 'stop'`), for the running handler and those of the
    messages held. A failure then is counted `dropped`, not logged as failed; the message is gone
    (at most once). The stop waits at most `stopTimeoutMs`. A pause aborts nothing.
  - mqtt: `MqttUnavailableError` (`op: 'stop'`), for the running handler and those of the messages
    held. A failure then is counted `dropped`, not logged as failed. After a stop the message is
    acknowledged; after a close it is not, so the server sends it again to the next session. A
    handler that ignores its signal is waited for up to its time limit. A pause aborts nothing.
- Errors of the library: Unavailable (503, marks the connection down), Quota (429), Timeout (504),
  and `QueueAuthenticationError` (500, refused credentials or grants, never marks the connection
  down), per driver in `errorClassOf`.
- Per-queue caches are bounded (`prd.6.1`): `maxQueues` (1000) here; an evicted client is closed.
- Isolated workers (common-1463, decided 2026-11-28): inside an isolated worker of `@leyyo/core`
  (`isolated.isWorker`) the producers open no connection of their own. broker `publish`, queue
  `add` / `addFlow`, pubsub `publish` and mqtt `publish` (and the `@Publish`, `@Enqueue`, `@Emit`,
  `@PublishTopic` methods) go to the main thread through `isolated.relay` of `@leyyo/core`
  (`src/relay.ts`: `leyyo.{area}.publish`, queue `leyyo.queue.add`) with the call's context; the
  main thread publishes on its connection of the same name and answers the result or the error,
  revived by FQN. JSON data crosses as the JSON that would be sent. The host registers the main
  thread's side at bootstrap and removes it at shutdown; in a worker the host does nothing (no
  connection, no listener, worker, subscriber or embedded broker). The cost is measured by
  `workspaces/base/bench/relay.bench.ts` of each area (`npm run bench`, tst.3; Apple M3 Max, Node.js 26.12.1, 2026-12-16; the
  worker's start taken off): a relayed call takes about 27 to 43 µs awaited one by one and about
  22 to 30 µs when many go at once, against about 1.3 to 3.6 µs on the main thread; each base
  README gives its area's numbers.
- Connection scope (sql-22, 2026-11-28): `connectionScope` of the options (`{Area}ConnectionScope`,
  `process` or `request`), given in code only; `connectionScopes` of the driver says which it runs,
  and the base refuses another at attach (options in code) or at the config read
  (`leyyo.{area}.unsupported-scope`). Every driver runs `process` only. With `request` the base
  refuses `eager` (the option, the driver's key or `QUEUE_EAGER`; `leyyo.queue.eager-request`) and,
  at start, a reader that pulls from the connection (`leyyo.queue.request-inbound`), as a reader
  lives past any request; a direct pulling call (`process` in pull mode) throws the same error.
  Under `request` the driver's default eagerness is ignored: the connection never opens at start. A driver built on another area's connection compares
  `connectionScope: 'process'` as no value in `shareOf`, so naming the default on one side still
  shares.
- Readers of an optional connection that was down (common-1590, 2026-12-02): the listeners,
  workers and subscribers that wait for it are mounted by the restore of the connection
  (`ConnectionSpec.restore` of `@leyyo/core`), which the core runs each time the connection is back
  and again with backoff while it fails, whatever the error; `mountWaiting` keeps a reader that
  fails and throws the first error, drops one only on a developer error, and the health check is
  `DOWN` (`waiting`, `connection: 'restoring'`) until all are mounted. The host's probe only asks
  the server (`connections.probe`).
- Waits between tries come from `@leyyo/util-retry` (`retryTool.delayOf`, `retryTool.wait`), never
  a local copy (`prd.5.4`); reconnects and receive loops spread their waits by ±20 %.
- Developer error keys are plain string literals (`err.2.4`), also for a family of keys
  (`leyyo.queue.no-flows`, `leyyo.queue.no-groups`, ...): one `new DeveloperError('...')` per key.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, named by their id
  (`[queue-t12] ...`, numbers from `commands/next-id.cjs` of leyyo/common-mono).
- `describe`/`test` are imported from `vitest` (never `it`); assertions use `node:assert`
  (`import { strict as assert } from 'node:assert'`), and `testMatch` of `@leyyo/core/testing`
  where it has no form (`same`, `like`, `error`, `anyOf`, `text`, `someOf`). Never Vitest's
  `expect`; ESLint asks for `test` and for an assertion in every test.
- Every driver runs the shared suite of `@leyyo/queue-testing` (`queueSuite`) against a real
  server when its own keys are set (`dsr.7.1`): `QUEUE_BULLMQ_URL` (`ly-redis`),
  `QUEUE_BULLMQ_CLUSTER_URL` (`ly-redis-cluster`, through a `CacheIoredis` set up with `.cluster()`),
  `QUEUE_PGBOSS_HOST` with `_PORT`, `_DATABASE`, `_USER` (or `SQL_POSTGRES_*`) and
  `QUEUE_PGBOSS_PASSWORD` (`ly-postgres`), and
  `QUEUE_AWS_ENDPOINT` (`ly-elasticmq`), and `QUEUE_QSTASH_BASE_URL` with `_TOKEN`,
  `_CURRENT_SIGNING_KEY`, `_NEXT_SIGNING_KEY` (the local server of `npx @upstash/qstash-cli dev`,
  which prints them); it is skipped otherwise.
  A run keeps its keys under a prefix (BullMQ), its tables in a schema (pg-boss) or its queues under
  a prefix (SQS) of its own and
  removes them at the end, so a shared server is fine.
- A suite gated on a real server says what it runs against, first in its `describe`:
  `vitestKit.useRealRun({ package, target, kind })` of `@leyyo/test/vitest`. A full run with the
  server keys set and `LEYYO_REAL_RUNS=1` (`LEYYO_REAL_RUNS=1 npm test`) records it in
  `docs/real-runs.json`; never with a filter (`-t`, one file), which would be recorded as the run
  of the package.
- The contract of every data source area (pool, setup, host, attach guard, optional connections,
  closed and dropped connections, health checks, hooks, metrics) runs from `dataSourceContractSuite` of `@leyyo/test/vitest` in
  `workspaces/base/test/contract.test.ts`, through the memory queue; the guard tests of every
  package are `guardSuite(...)`. Config sources, thrown errors, waits, recording transports and
  the keys of a server suite come from `testTool` of `@leyyo/core/testing`.

## Before committing

`npm run check` must pass. Packages version on their own: every commit raises the version of each
package it changes and leaves the others as they are. Stage the files (`git add`), then
`leyyo commit "<message>"` raises the build number of the changed packages when needed
(`leyyo bump minor -w <workspace>` and the like for a bigger step). The pre-commit hook
(`leyyo guard`) refuses a commit that leaves a changed package at its version in `HEAD` or moves the
version of a package that did not change.
