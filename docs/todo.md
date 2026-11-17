# Later phases

## From the notes (user, 2026-11-17)

- [7][mid] **Stop running handlers on shutdown**: `stopping` only frees overrun slots
  (`base/src/base.ts` near 1300 and 1875); a handler's signal is aborted only by its timeout (audit
  3, g3 M3).
- [8][low] bullmq throws a bare `BaseError` (`bullmq/src/bullmq.ts` near 406); give it a class
  (g:err.1.2).

## Docs out of date (user, 2026-11-17)

Found while writing `docs/use-cases.md`; the code is right, the docs follow it.

- [9][mid] The env table of `workspaces/pgboss/README.md` misses `QUEUE_PGBOSS_CALL_TIMEOUT_MS`,
  `_JOB_TIMEOUT_MS` and `_HEARTBEAT_SECONDS` (check `_JOB_GRACE_MS` and `_MAX_QUEUES` too).
- [10][mid] The errors table of `workspaces/base/README.md` misses `QueueJobInvalidError`, which its
  text names and the code has.

## From the SDK list (user, 2026-11-18)

- [11][low] Add **Upstash QStash** as a queue driver: jobs delivered over HTTP to a route of the
  service, its signature checked (leyyo/server-mono [37]).
