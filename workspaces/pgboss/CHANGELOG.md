# Changelog

## 2.0.61 (2026-12-29)

The comparison repository is named vs-nest-mono

## 2.0.60 (2026-12-28)

a failed open is an error of the queue with every driver, the library's error its cause; BullMQ lets no cache error out (broker-644)

## 2.0.59 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.58 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.57 (2026-12-25)

queue: leases, tries and poison jobs hold in every driver; outgoing calls end with the job's time

## 2.0.54 (2026-12-24)

READMEs: the lists of environment keys, errors, codes and literals written by leyyo-build lists and checked with the others (broker-11)

## 2.0.53 (2026-12-23)

tests: suites against real servers record their run with vitestKit.useRealRun (site-33)

## 2.0.52 (2026-12-16)

Tests build SQL errors with connection (dsr.10.4); @leyyo/sql ^2.0.44

## 2.0.51 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.50 (2026-12-16)

Name the wait of a killed pg-boss worker's job and the heartbeat in the README (queue-277)

## 2.0.49 (2026-12-16)

Waiting jobs on pg-boss and SQS (broker-298)

## 2.0.48 (2026-12-14)

Mark the Node.js-only packages: the node-only keyword and the runtime line of the README (key.1.8)

## 2.0.47 (2026-12-11)

queue-mono: raise the floors the publish asked for

## 2.0.46 (2026-12-11)

queue: unique suite prefixes, event ledger

## 2.0.45 (2026-12-10)

queue-pgboss: a job failed at its first try keeps its reason in listFailed

## 2.0.44 (2026-12-10)

Queue: cancel driver probes and stalled stops; a plain close gives jobs their grace

## 2.0.43 (2026-12-07)

Outbox gives back an unsent claim on stop and never sends a job twice; gate the host on startup

## 2.0.42 (2026-12-04)

queue: add a job in the transaction of its record (outbox); name the queue connection in foreign errors
