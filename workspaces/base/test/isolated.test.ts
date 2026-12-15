import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  tracing,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { QueueHost, queues, workers, type Job } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import type { MailReport } from './fixtures/isolated/mail-report.ts';
import { FakeTracer } from './fixtures/fake-tracer.ts';

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  connections.$testReset();
  queues.$testReset();
  await testResets.$testRun();
});

/** The worker loads the TypeScript sources, as the test process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/queue-mono', '--import', 'tsx'],
};
const report = isolated.entry<MailReport>(
  'queue-test.MailReport',
  new URL('./fixtures/isolated/mail-report.ts', import.meta.url),
);

describe('isolated workers', { timeout: 30_000 }, () => {
  test('[queue-t245] an add in an isolated worker goes to the main thread connection with the call context; its error comes back', async () => {
    const queue = QueueMemory.create().configure({ retries: 0 }).attach();
    await queue.connect();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    const received: Job[] = [];
    const processor = await queue.process({
      queue: 'emails.send-receipt',
      handler: (job) => {
        received.push(job);
        return Promise.resolve();
      },
    });
    const { added, callerId } = await asl.run('cron', async () => ({
      added: await report.run('add', ['o-7'], OPTIONS),
      callerId: asl.correlationId,
    }));
    assert.equal(added.correlationId, callerId);
    await testTool.until(() => received.length === 1);
    const [job] = received;
    assert.equal(job?.id, added.id);
    assert.deepEqual(job.data, { orderId: 'o-7' });
    assert.equal(job.headers['correlation-id'], callerId);

    const refused = await report.run('addReserved', [], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.queue.reserved-header');
    assert.match(refused.stack ?? '', /<isolated main thread> \(relay leyyo\.queue\.add\)/);
    await processor.stop();
    await host.close();
    assert.equal(isolated.relay.has('leyyo.queue.add'), false);
  });

  /** A memory queue served to workers, and the jobs its processor received. */
  async function served(): Promise<{ received: Job[]; close: () => Promise<void> }> {
    const queue = QueueMemory.create().configure({ retries: 0 }).attach();
    await queue.connect();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    const received: Job[] = [];
    const processor = await queue.process({
      queue: 'emails.send-receipt',
      handler: (job) => {
        received.push(job);
        return Promise.resolve();
      },
    });
    return {
      received,
      close: async () => {
        await processor.stop();
        await host.close();
      },
    };
  }

  test('[queue-t322] the adds a worker starts at once reach the main thread in the order it made them', async () => {
    const { received, close } = await served();
    await report.run('addAtOnce', [20], OPTIONS);
    await testTool.until(() => received.length === 20);
    assert.deepEqual(
      received.map((j) => (j.data as { orderId: string }).orderId),
      Array.from({ length: 20 }, (_, index) => `o-${String(index)}`),
    );
    await close();
  });

  test('[queue-t323] the trace of the worker reaches the add of the main thread (traceparent)', async () => {
    tracing.use(new FakeTracer());
    const { received, close } = await served();
    const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
    await report.run('addTraced', [traceId], OPTIONS);
    await testTool.until(() => received.length === 1);
    assert.match(String(received[0]?.headers['traceparent']), new RegExp(`^00-${traceId}-`));
    await close();
  });
});
