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
BullMqQueue.create()
  .redis('main')
  .queue({ retries: 5, retryDelayMs: 2000, isBackoff: true })
  .attach();
queues.get(); // the `default` connection
```

- `.queue(...)` takes the Leyyo options every driver understands: `retries` (3), `retryDelayMs`
  (1000) and `isBackoff` (the wait doubles before each further try). A job may give its own.
- `QueueHost` opens every connection at bootstrap, starts the workers, and stops them before it
  closes the connections at shutdown. A setup that is never attached stops the start.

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

await queues.get().getJob('emails.send-welcome', id); // { state, attempts, progress }
```

- Queue names are `<domain>.<command>` in kebab-case.
- Every job runs in an `event` context with the correlation id of the call that added it;
  `messaging` holds the driver, the queue, the job id and the try.
- A driver says what its system cannot do: `hasPriority`, `hasProgress`, `hasJobState`,
  `hasUniqueKey`; a priority above 0, `job.progress`, `getJob` and a `key` are refused there.
- A rejection is a failed try. A `ValidationError` fails the job at once; after its last try a job
  stays `failed` (`JobState`: `waiting`, `delayed`, `active`, `completed`, `failed`).

## Workers and dispatchers

```ts
@Worker()
export class WelcomeMailWorker {
  @OnJob('emails.send-welcome', { concurrency: 5 })
  @Input(SendWelcomeDto)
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
```

- Data that does not pass `@Input` is not added by a dispatcher, and fails a job at once in a
  worker. A queue has one worker method per process.

## Health and metrics

When the application has imported `@leyyo/app-infra`, `QueueHost` gives every connection a
non-critical health check, `queue-<name>` (`Queue.ping`), and `queueMetrics` measures the jobs on
the metrics endpoint:

| Metric                       | Labels                          |
| ---------------------------- | ------------------------------- |
| `queue_jobs_added_total`     | `connection`, `queue`           |
| `queue_jobs_processed_total` | `connection`, `queue`, `result` |
| `queue_job_duration_seconds` | `connection`, `queue`           |

Every try of a job is counted once. `result` is `completed`, `retried` (the try failed and the job
is tried again) or `failed` (the last try failed, or a failure no try fixes, such as a
`ValidationError`). The duration is that of one try. Without `@leyyo/app-infra` nothing is
measured.

## Tests

`MemoryQueue` of `@leyyo/queue/testing` behaves as a server would and keeps every job in `native`.
Drivers run `queueSuite` against their server.
