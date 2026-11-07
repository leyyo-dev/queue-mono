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

 ░██████ ░██    ░██    ░██ ░███████
      ░██░██    ░██    ░██░██
 ░███████ ░██  ░████  ░██  ░███████
░██   ░██  ░██░██ ░██░██         ░██
 ░█████░██  ░███   ░███    ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/queue-aws

The AWS drivers of the Leyyo job queue: jobs in Amazon SQS, for services that run on AWS. Events
on AWS (SNS + SQS) belong to leyyo/broker-mono.

```bash
npm install @leyyo/core @leyyo/queue @leyyo/queue-aws
```

```ts
AwsSqsQueue.create().sqs({ region: 'eu-central-1' }).attach(); // credentials from the environment
```

- `.sqs(...)` takes the options of the SQS client as they are (`region`, `credentials`,
  `endpoint`, ...). `connect` lists one queue, so a wrong address or account fails at start.
- A Leyyo queue is an SQS standard queue of the same name with `_` for `.`
  (`emails.send-welcome` → `emails_send-welcome`), created the first time it is used. With
  `--failed` it is at most 80 characters.
- Retries are done by hiding the message again for its wait (whole seconds, at most 12 hours); the
  tries and waits travel in the message, since SQS keeps no options per message. A running job
  stays hidden while it runs (renewed every 10 seconds).
- A job that fails for good is moved to `<name>--failed`, with the name of its error (`e`) and its
  tries (`a`).
- SQS has no priorities (`hasPriority`), no progress (`hasProgress`), no unique keys
  (`hasUniqueKey`) and cannot read a job by its id (`hasJobState`); the base refuses them. Delays are whole seconds, at most 15 minutes.
- Standard queues deliver at least once: now and then a job runs twice, so handlers are idempotent.
- The SQS client is re-exported: `import { sqs } from '@leyyo/queue-aws'`.
