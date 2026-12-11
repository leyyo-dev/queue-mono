import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { logger } from '@leyyo/core';
import { queues } from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

const QUEUE = 'emails.send-welcome';

/** A connected memory queue. */
async function open(options: QueueMemoryOptions = {}): Promise<QueueMemory> {
  const queue = QueueMemory.create('main').configure(options).attach();
  await queue.connect();
  return queue;
}

/** The headers of a job the outbox's relay added. */
function relayed(eventId: string): { data: object; headers: Record<string, string> } {
  return { data: {}, headers: { 'event-id': eventId } };
}

afterEach(() => {
  queues.$testReset();
});

describe('events of the outbox (outbox-65)', () => {
  test('[queue-t314] a second job of an event a job finished is dropped as done, its handler not run', async () => {
    const queue = await open();
    let runs = 0;
    await queue.process({
      queue: QUEUE,
      handler: () => {
        runs++;
        return Promise.resolve();
      },
    });
    const lines = logger.$testCapture();
    await queue.add(QUEUE, relayed('e-1'));
    await queue.drain();
    const second = await queue.add(QUEUE, relayed('e-1'));
    await queue.drain();
    assert.equal(runs, 1);
    assert.equal((await queue.findJob(QUEUE, second))?.state, 'completed');
    assert.equal(
      lines.filter(
        (l) =>
          l.message === 'a job whose event was finished or runs in another job is dropped' &&
          l.fields?.['eventId'] === 'e-1',
      ).length,
      1,
    );
    // Another event and another queue are not the same event.
    await queue.add(QUEUE, relayed('e-2'));
    await queue.drain();
    assert.equal(runs, 2);
  });

  test('[queue-t315] a failed try keeps no event: its retry runs, and a copy after it succeeded is dropped', async () => {
    const queue = await open();
    let runs = 0;
    await queue.process({
      queue: QUEUE,
      handler: () => {
        runs++;
        return runs === 1 ? Promise.reject(new Error('down')) : Promise.resolve();
      },
    });
    const first = await queue.add(QUEUE, { ...relayed('e-1'), retries: 1, retryDelayMs: 10 });
    await queue.drain();
    assert.equal(runs, 2);
    assert.equal((await queue.findJob(QUEUE, first))?.state, 'completed');
    await queue.add(QUEUE, relayed('e-1'));
    await queue.drain();
    assert.equal(runs, 2);
  });

  test('[queue-t316] jobs without an event-id, an eventWindowMs of 0 and a window that ended never drop a job', async () => {
    const plain = await open();
    let runs = 0;
    await plain.process({
      queue: QUEUE,
      handler: () => {
        runs++;
        return Promise.resolve();
      },
    });
    await plain.add(QUEUE, { data: {} });
    await plain.add(QUEUE, { data: {} });
    await plain.drain();
    assert.equal(runs, 2);
    queues.$testReset();

    const off = await open({ eventWindowMs: 0 });
    runs = 0;
    await off.process({
      queue: QUEUE,
      handler: () => {
        runs++;
        return Promise.resolve();
      },
    });
    await off.add(QUEUE, relayed('e-1'));
    await off.drain();
    await off.add(QUEUE, relayed('e-1'));
    await off.drain();
    assert.equal(runs, 2);
    queues.$testReset();

    const short = await open({ eventWindowMs: 30 });
    runs = 0;
    await short.process({
      queue: QUEUE,
      handler: () => {
        runs++;
        return Promise.resolve();
      },
    });
    await short.add(QUEUE, relayed('e-1'));
    await short.drain();
    await new Promise((resolve) => setTimeout(resolve, 60));
    await short.add(QUEUE, relayed('e-1'));
    await short.drain();
    assert.equal(runs, 2);
  });

  test('[queue-t317] a copy taken while the first job of its event runs is dropped; the first one finishes it', async () => {
    const queue = await open();
    let runs = 0;
    const release = Promise.withResolvers<undefined>();
    await queue.process({
      queue: QUEUE,
      concurrency: 2,
      handler: async () => {
        runs++;
        await release.promise;
      },
    });
    await queue.add(QUEUE, relayed('e-1'));
    const copy = await queue.add(QUEUE, relayed('e-1'));
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(runs, 1);
    assert.equal((await queue.findJob(QUEUE, copy))?.state, 'completed');
    release.resolve(undefined);
    await queue.drain();
    await queue.add(QUEUE, relayed('e-1'));
    await queue.drain();
    assert.equal(runs, 1);
  });
});
