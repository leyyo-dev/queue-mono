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

   ░██                        ░██   ░██
   ░██                        ░██
░████████░███████  ░███████░████████░██░████████  ░████████
   ░██  ░██    ░██░██         ░██   ░██░██    ░██░██    ░██
   ░██  ░█████████ ░███████   ░██   ░██░██    ░██░██    ░██
   ░██  ░██              ░██  ░██   ░██░██    ░██░██   ░███
    ░████░███████  ░███████    ░████░██░██    ░██ ░█████░██
                                                        ░██
                                                  ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 queue
🟩 testing
🟩 stable
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

Runtime: Node.js only (test tooling).

# @leyyo/queue-testing

The shared tests of the queue packages, on Vitest: every package built on `@leyyo/queue` runs
them from its own test file against its own connection, so all of them keep the same behaviour.

```bash
npm install --save-dev vitest @leyyo/queue-testing
```

```ts
import { queueSuite } from '@leyyo/queue-testing';

queueSuite(2, async (prefix) => ({ queue, dispose }), 20_000);
```

It is a test package: a dev dependency of tests only, never a dependency of production code, so
an application installed with `npm ci --omit=dev` carries neither it nor Vitest. The fakes that
need no Vitest (memory drivers and helpers) stay in `@leyyo/queue/testing`.

## Exports

- `queueSuite`: the behaviour every queue driver must have; a driver without job states, priorities, progress or cancel is checked on what its handlers see and on the errors it must give. A target with `readsWaiting: true` must count the waiting jobs of its workers (queue-t197). It checks the deadline of a job too: one taken in time runs with the time left, one taken after it is not run and fails for good (queue-t325, queue-t326; `@leyyo/core` 2.0.266 or later).

Types:

- `QueueSuiteFactory`: opens a connection; `prefix` is made of the process id, the time the suite was declared and the count of suites declared in this process (`t<pid>x<ms>n<count>`), so suites of other processes, of other test runs or declared in the same millisecond get queues of their own.
- `QueueSuiteTarget`: a connected queue, with how to clean up afterwards.
