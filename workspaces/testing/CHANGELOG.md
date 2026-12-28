# Changelog

## 2.0.17 (2026-12-28)

a failed open is an error of the queue with every driver, the library's error its cause; BullMQ lets no cache error out (broker-644)

## 2.0.16 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.15 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.14 (2026-12-25)

queue: leases, tries and poison jobs hold in every driver; outgoing calls end with the job's time

## 2.0.13 (2026-12-19)

queue: a deadline per job, an expired job is not run and fails (server-441)

## 2.0.12 (2026-12-16)

Waiting jobs on pg-boss and SQS (broker-298)

## 2.0.11 (2026-12-14)

Mark the Node.js-only packages: the node-only keyword and the runtime line of the README (key.1.8)

## 2.0.10 (2026-12-11)

queue: unique suite prefixes, event ledger

## 2.0.9 (2026-12-10)

queue-pgboss: a job failed at its first try keeps its reason in listFailed

## 2.0.8 (2026-12-10)

queue: an error of a client status ends the tries of a job (queue-276)

## 2.0.7 (2026-12-07)

Outbox gives back an unsent claim on stop and never sends a job twice; gate the host on startup
