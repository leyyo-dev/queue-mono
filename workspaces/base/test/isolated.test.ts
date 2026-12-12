import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { QueueHost, queues, workers, type Job } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';
import type { MailReport } from './fixtures/isolated/mail-report.ts';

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
});
