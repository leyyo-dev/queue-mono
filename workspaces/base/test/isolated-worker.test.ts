import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  config,
  connections,
  findByFqn,
  isolated,
  lazyRecords,
  logger,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { QueueHost, queues, workers } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

const FQN = 'queue-test.IsolatedReportWorker';
const QUEUE = 'reports.isolated-build';
const URL_OF = new URL('./fixtures-isolated/report.worker.ts', import.meta.url).href;
const DATA = { options: {}, methods: [{ member: 'build', args: [QUEUE] }] };

beforeEach(() => {
  // Worker threads of the tests load the TypeScript sources of the packages, as this process does.
  isolated.$testUseExecArgv(['--conditions=@leyyo/queue-mono', '--import', 'tsx']);
});

afterEach(async () => {
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  config.$testReset();
  catalog.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** The record `leyyo extract` writes for the worker; `loads` counts imports on this thread. */
const register = (): { loads: number } => {
  const counter = { loads: 0 };
  lazyRecords.register({
    fqn: FQN,
    kind: 'worker',
    file: 'test/fixtures-isolated/report.worker.ts',
    data: DATA,
    hash: lazyRecords.hashOf('worker', DATA),
    load: () => {
      counter.loads++;
      return Promise.resolve();
    },
    url: URL_OF,
    isolated: true,
  });
  return counter;
};

describe('a worker of @Lazy() @Isolated()', { timeout: 60_000 }, () => {
  test('[queue-t258] runs each job in a worker thread of its own with its context and progress, never loading the class here', async () => {
    config.load({ sources: [testTool.source()] });
    const counter = register();
    const lines = logger.$testCapture();
    const main = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const id = await main.add(QUEUE, { data: 'r-1' });
      await testTool.until(() => lines.some((l) => l.message === 'job built'), {
        timeoutMs: 20_000,
      });
      const built = lines.find((l) => l.message === 'job built');
      testMatch.like(built?.fields, { data: 'r-1', isWorker: true, jobId: id });
      // The worker thread ran the job in the context the connection opened.
      assert.equal(built?.fields?.['correlationId'], built?.context?.correlationId);
      await testTool.until(async () => (await main.findJob(QUEUE, id))?.state === 'completed', {
        timeoutMs: 20_000,
      });
      // Its progress came back and was saved.
      testMatch.like(await main.findJob(QUEUE, id), { progress: 50 });
      assert.equal(counter.loads, 0);
      assert.equal(findByFqn(FQN), undefined);
    } finally {
      await host.close();
    }
  });

  test('[queue-t259] an error of the job is revived as its class and fails the try', async () => {
    config.load({ sources: [testTool.source()] });
    register();
    const lines = logger.$testCapture();
    const main = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const id = await main.add(QUEUE, { data: 'missing', retries: 0 });
      await testTool.until(async () => (await main.findJob(QUEUE, id))?.state === 'failed', {
        timeoutMs: 20_000,
      });
      // The error of the worker thread, as its class, with its params and the worker's stack.
      const failed = lines.find((l) => l.message === 'a job failed and is not tried again');
      testMatch.like(failed?.error, {
        name: 'leyyo.core.NotFoundError',
        params: { entity: 'report', id: 'missing' },
      });
      assert.ok(failed?.error?.stack?.includes('<isolated worker>'));
    } finally {
      await host.close();
    }
  });

  test('[queue-t260] the stop of the worker aborts the signal of the worker thread', async () => {
    config.load({ sources: [testTool.source()] });
    register();
    const lines = logger.$testCapture();
    const main = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      await main.add(QUEUE, { data: 'wait', retries: 0 });
      await testTool.until(() => isolated.running === 1, { timeoutMs: 20_000 });
      await workers.stop();
      await testTool.until(() => lines.some((l) => l.message === 'job aborted'), {
        timeoutMs: 20_000,
      });
      await testTool.until(() => isolated.running === 0, { timeoutMs: 20_000 });
      assert.equal(lines.filter((l) => l.message === 'job aborted').length, 1);
    } finally {
      await host.close();
    }
  });

  test('[queue-t382] a job that ends its work after the stop is completed, and the calls it makes are not cut', async () => {
    config.load({ sources: [testTool.source()] });
    register();
    const lines = logger.$testCapture();
    const main = QueueMemory.create().configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      const id = await main.add(QUEUE, { data: 'finish', retries: 0 });
      await testTool.until(async () => (await main.findJob(QUEUE, id))?.progress === 10, {
        timeoutMs: 20_000,
      });
      await workers.stop();
      testMatch.like(await main.findJob(QUEUE, id), { state: 'completed' });
      testMatch.like(lines.find((l) => l.message === 'job finished')?.fields, { isCut: false });
    } finally {
      await host.close();
    }
  });
});
