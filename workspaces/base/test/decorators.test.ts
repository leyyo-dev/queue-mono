import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  DeveloperError,
  Field,
  Input,
  logger,
  messaging,
  stereotypes,
  ValidationError,
  type HandlerContext,
} from '@leyyo/core';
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
  @Field('text')
  to!: string;

  @Field('integer')
  templateId!: number;
}

const got: { data: unknown; job: Job; correlationId: string | undefined; system: unknown }[] = [];

@Worker()
class WelcomeMailWorker {
  @OnJob('emails.send-welcome', { concurrency: 2 })
  @Input(SendWelcome)
  send(data: SendWelcome, ctx: HandlerContext): Promise<void> {
    got.push({
      data,
      job: ctx.get(QUEUE_JOB),
      correlationId: asl.correlationId,
      system: messaging.system,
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

/** Waits a little for the memory queue to run what it has. */
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 20));

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  queues.$testReset();
  logger.$testReset();
  got.length = 0;
});

describe('[7.1] worker', () => {
  it('[7.1.1] runs a job with its input, job and correlation id', async () => {
    const queue = await open();
    await workers.mount({ workers: [WelcomeMailWorker] });
    const id = await asl.run(
      'test',
      () => queue.add('emails.send-welcome', { data: { to: 'a@b.c', templateId: 1 } }),
      { correlationId: 'c-1' },
    );
    await settle();
    expect(got).toHaveLength(1);
    expect(got[0]?.data).toBeInstanceOf(SendWelcome);
    expect(got[0]?.job).toMatchObject({ id, queue: 'emails.send-welcome', attempt: 1 });
    expect(got[0]?.correlationId).toBe('c-1');
    expect(got[0]?.system).toBe('memory');
    expect(workers.list().map((p) => p.queue)).toEqual(['emails.send-welcome']);
    expect(stereotypes.of(WelcomeMailWorker)?.kind).toBe('worker');
  });

  it('[7.1.2] data that breaks the input fails the job at once', async () => {
    const queue = await open();
    await workers.mount({ workers: [WelcomeMailWorker] });
    const id = await queue.add('emails.send-welcome', {
      data: { to: 'a@b.c', templateId: 'many' },
      retries: 3,
    });
    await settle();
    expect(got).toHaveLength(0);
    expect(await queue.getJob('emails.send-welcome', id)).toMatchObject({
      state: 'failed',
      attempts: 1,
    });
  });

  it('[7.1.3] a worker takes the connection of its options', async () => {
    await open();
    await expect(workers.mount({ workers: [ElsewhereWorker] })).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.queue.not-found' }),
    );
  });

  it('[7.1.4] a queue has one worker method per process', async () => {
    await open();
    const error = await workers
      .mount({ workers: [WelcomeMailWorker, SecondMailWorker] })
      .catch((e: unknown) => e);
    expect((error as DeveloperError).code).toBe('leyyo.queue.duplicate-queue');
    expect(workers.list()).toEqual([]);
  });
});

describe('[7.2] dispatcher', () => {
  it('[7.2.1] adds the checked data as a job with its version and options', async () => {
    const queue = await open();
    const id = await new MailDispatcher().sendWelcome(
      { to: 'a@b.c', templateId: 1 },
      { delayMs: 5_000 },
    );
    const job = queue.native.get(id);
    expect(job?.queue).toBe('emails.send-welcome');
    expect(job?.state).toBe('delayed');
    expect(job?.wire.headers['data-version']).toBe('2');
    expect(JSON.parse(job?.wire.value ?? '')).toEqual({ to: 'a@b.c', templateId: 1 });
    expect(stereotypes.of(MailDispatcher)?.kind).toBe('dispatcher');
    await queue.close();
  });

  it('[7.2.2] data that breaks the input is not added', async () => {
    const queue = await open();
    await expect(
      new MailDispatcher().sendWelcome({
        to: 'a@b.c',
        templateId: 'many',
      } as unknown as SendWelcome),
    ).rejects.toThrow(ValidationError);
    expect(queue.native.size).toBe(0);
  });

  it('[7.2.3] an @Enqueue method outside a dispatcher is a developer error', () => {
    expect(() => enqueued({})).toThrow(DeveloperError);
    expect(() => {
      @Dispatcher()
      class EmptyDispatcher {}
      return new EmptyDispatcher();
    }).toThrow(expect.objectContaining({ code: 'leyyo.queue.no-enqueue' }));
  });
});
