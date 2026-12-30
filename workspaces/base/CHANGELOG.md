# Changelog

## 2.0.104 (2026-12-30)

test: the hub tests run against MemoryHub of @leyyo/common-testing

## 2.0.103 (2026-12-28)

a failed open is an error of the queue with every driver, the library's error its cause; BullMQ lets no cache error out (broker-644)

## 2.0.102 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.101 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.100 (2026-12-26)

docs: the calls of an isolated handler are cut by its timeout, never by a stop

## 2.0.99 (2026-12-25)

an isolated handler is told of a stop and may end its work; only its timeout ends it (core ^2.0.299)

## 2.0.98 (2026-12-25)

queue: the docs name HUB_MESSAGING_COMMANDS, the variable the code reads

## 2.0.97 (2026-12-25)

queue: leases, tries and poison jobs hold in every driver; outgoing calls end with the job's time

## 2.0.95 (2026-12-24)

a declared writer is kept apart from the bounded writer cache, so a hook attached later always learns it; the late hook runs in the driver suite

## 2.0.94 (2026-12-24)

READMEs: the lists of environment keys, errors, codes and literals written by leyyo-build lists and checked with the others (broker-11)

## 2.0.93 (2026-12-23)

a hook attached late reads the endpoints again from the pool; a reopened connection gives its declared writers again (prd.11)

## 2.0.92 (2026-12-23)

the host uses the core's attach watch; a leftover source attached at the end of the start is awaited and fails the start (record-39)

## 2.0.91 (2026-12-23)

a connection attached after the host's bootstrap is opened, checked and closed by the host, with its decorated classes (record-39)

## 2.0.90 (2026-12-19)

queue: a deadline per job, an expired job is not run and fails (server-441)

## 2.0.89 (2026-12-18)

Move the pool onto core's dataSourcePools (common-1980)

## 2.0.88 (2026-12-17)

Listen part of the contract suite (test-153)

## 2.0.87 (2026-12-17)

Lazy part of the data-source contract suite (test-153)

## 2.0.86 (2026-12-16)

Tests build SQL errors with connection (dsr.10.4); @leyyo/sql ^2.0.44

## 2.0.85 (2026-12-16)

Add the relay bench

## 2.0.84 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.83 (2026-12-16)

Test a host started again after a shutdown whose stop timed out (queue-295)

## 2.0.82 (2026-12-16)

Show the caller of a dispatcher in the queue README (queue-279)

## 2.0.81 (2026-12-16)

BullMQ fails a try with QueueTryFailedError, not a bare BaseError (queue-8)

## 2.0.80 (2026-12-16)

Host starts its connections with connections.startAll (llm-12)

## 2.0.79 (2026-12-16)

Waiting jobs on pg-boss and SQS (broker-298)

## 2.0.78 (2026-12-16)

Test the relay's order and trace in a worker (broker-356)

## 2.0.77 (2026-12-15)

The lines written after a handler carry the trace of the message (broker-347)

## 2.0.76 (2026-12-14)

Prove end to end that a worker of the call scope gets one instance per job and a job carries the call's language (common-1392)

## 2.0.75 (2026-12-12)

queue: workers start in @OnServe, after the start checks (common-1774)

## 2.0.74 (2026-12-11)

queue: jobs run in the queue call kind, apart from a broker's event (common-1760)

## 2.0.73 (2026-12-11)

queue: unique suite prefixes, event ledger

## 2.0.72 (2026-12-10)

queue: an error of a client status ends the tries of a job (queue-276)

## 2.0.71 (2026-12-10)

Queue: cancel driver probes and stalled stops; a plain close gives jobs their grace

## 2.0.70 (2026-12-07)

Remove the connection's own outbox table; jobs added in a transaction go into @leyyo/outbox

## 2.0.69 (2026-12-07)

Write jobs added in a transaction into @leyyo/outbox, deprecate the own outbox table

## 2.0.68 (2026-12-07)

Outbox gives back an unsent claim on stop and never sends a job twice; gate the host on startup

## 2.0.67 (2026-12-04)

queue: add a job in the transaction of its record (outbox); name the queue connection in foreign errors

## 2.0.66 (2026-12-04)

A first read of 0 writes the queue_jobs_waiting sample

## 2.0.65 (2026-12-03)

The last failed try of a job says it is given up; typed worker sample
