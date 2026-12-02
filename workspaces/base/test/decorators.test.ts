import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  CALL_REQUEST,
  DeveloperError,
  Field,
  Input,
  logger,
  messaging,
  Output,
  stereotypes,
  ValidationError,
  type HandlerContext,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  Dispatcher,
  Enqueue,
  enqueued,
  OnJob,
  QUEUE_JOB,
  queues,
  Worker,
  workers,
  type DispatchOptions,
  type Job,
} from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

class SendWelcome {
  @Field('leyyo.core.PlainText')
  to!: string;

  @Field('leyyo.core.Integer')
  templateId!: number;
}

const got: {
  data: unknown;
  job: Job;
  correlationId: string | undefined;
  system: unknown;
  request: unknown;
}[] = [];

@Worker()
class WelcomeMailWorker {
  @OnJob('emails.send-welcome', { concurrency: 2 })
  @Input(SendWelcome)
  @Output('undefined')
  send(data: SendWelcome, ctx: HandlerContext): Promise<void> {
    got.push({
      data,
      job: ctx.get(QUEUE_JOB),
      correlationId: asl.correlationId,
      system: messaging.system,
      request: ctx.find(CALL_REQUEST),
    });
    return Promise.resolve();
  }
}

@Worker({ connection: 'other' })
class ElsewhereWorker {
  @OnJob('emails.send-welcome')
  send(): Promise<void> {
    return Promise.resolve();
  }
}

@Worker()
class SecondMailWorker {
  @OnJob('emails.send-welcome')
  send(): Promise<void> {
    return Promise.resolve();
  }
}

@Dispatcher()
class MailDispatcher {
  @Enqueue('emails.send-welcome', { dataVersion: 2 })
  @Input(SendWelcome)
  sendWelcome(data: SendWelcome, options?: DispatchOptions): Promise<string> {
    return enqueued(data, options);
  }
}

/** A connected memory queue named `main`. */
async function open(): Promise<QueueMemory> {
  const queue = QueueMemory.create().configure({}).attach();
  await queue.connect();
  return queue;
}

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  queues.$testReset();
  logger.$testReset();
  got.length = 0;
});

describe('worker', () => {
  test('[queue-t69] runs a job with its input, job and correlation id', async () => {
    const queue = await open();
    await workers.mount({ workers: [WelcomeMailWorker] });
    const id = await asl.run(
      'test',
      () => queue.add('emails.send-welcome', { data: { to: 'a@b.c', templateId: 1 } }),
      { correlationId: 'c-1' },
    );
    await testTool.settle(20);
    assert.equal(got.length, 1);
    assert.ok(got[0]?.data instanceof SendWelcome);
    testMatch.like(got[0].job, { id, queue: 'emails.send-welcome', attempt: 1 });
    assert.equal(got[0].correlationId, 'c-1');
    assert.equal(got[0].system, 'memory');
    testMatch.same(
      workers.list().map((p) => p.queue),
      ['emails.send-welcome'],
    );
    assert.equal(stereotypes.of(WelcomeMailWorker)?.kind, 'worker');
  });

  test('[queue-t257] the headers of a job are the request of its caller, names in lower case', async () => {
    const queue = await open();
    await workers.mount({ workers: [WelcomeMailWorker] });
    await queue.add('emails.send-welcome', {
      data: { to: 'a@b.c', templateId: 1 },
      headers: { 'Idempotency-Key': 'k-1', Authorization: 'Bearer t-1' },
    });
    await testTool.settle(20);
    testMatch.like(got[0]?.request, {
      headers: { 'idempotency-key': 'k-1', authorization: 'Bearer t-1' },
      query: {},
    });
  });

  test('[queue-t70] data that breaks the input fails the job at once', async () => {
    const queue = await open();
    await workers.mount({ workers: [WelcomeMailWorker] });
    const id = await queue.add('emails.send-welcome', {
      data: { to: 'a@b.c', templateId: 'many' },
      retries: 3,
    });
    await testTool.settle(20);
    assert.equal(got.length, 0);
    testMatch.like(await queue.findJob('emails.send-welcome', id), {
      state: 'failed',
      attempts: 1,
    });
  });

  test('[queue-t71] a worker takes the connection of its options', async () => {
    await open();
    await assert.rejects(
      workers.mount({ workers: [ElsewhereWorker] }),
      testMatch.error({ code: 'leyyo.queue.not-found' }),
    );
  });

  test('[queue-t72] a queue has one worker method per process', async () => {
    await open();
    const error = await workers
      .mount({ workers: [WelcomeMailWorker, SecondMailWorker] })
      .catch((e: unknown) => e);
    assert.equal((error as DeveloperError).code, 'leyyo.queue.duplicate-queue');
    testMatch.same(workers.list(), []);
  });
});

describe('dispatcher', () => {
  test('[queue-t73] adds the checked data as a job with its version and options', async () => {
    const queue = await open();
    const id = await new MailDispatcher().sendWelcome(
      { to: 'a@b.c', templateId: 1 },
      { delayMs: 5_000 },
    );
    const job = queue.native.get(id);
    assert.equal(job?.queue, 'emails.send-welcome');
    assert.equal(job.state, 'delayed');
    assert.equal(job.wire.headers['data-version'], '2');
    testMatch.same(JSON.parse(job.wire.value), { to: 'a@b.c', templateId: 1 });
    assert.equal(stereotypes.of(MailDispatcher)?.kind, 'dispatcher');
    await queue.close();
  });

  test('[queue-t74] data that breaks the input is not added', async () => {
    const queue = await open();
    await assert.rejects(
      new MailDispatcher().sendWelcome({
        to: 'a@b.c',
        templateId: 'many',
      } as unknown as SendWelcome),
      ValidationError,
    );
    assert.equal(queue.native.size, 0);
  });

  test('[queue-t75] an @Enqueue method outside a dispatcher is a developer error', () => {
    assert.throws(() => enqueued({}), DeveloperError);
    assert.throws(
      () => {
        @Dispatcher()
        class EmptyDispatcher {}
        return new EmptyDispatcher();
      },
      testMatch.error({ code: 'leyyo.queue.no-enqueue' }),
    );
  });
});
