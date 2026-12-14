import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { asl, callLanguage, Injectable, type AnyClass, type CallScoped } from '@leyyo/core';
import { OnJob, QueueHost, queues, Worker, workers } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

/** The instance and the language each job of the workers below ran with. */
const seen: { readonly instance: number; readonly language: string | undefined }[] = [];
let made = 0;
let released = 0;

@Worker()
@Injectable({ scope: 'call' })
class PerJobWorker implements CallScoped {
  private readonly _instance = ++made;

  complete(): void {
    // Nothing to finish.
  }

  fail(): void {
    // Nothing to undo.
  }

  release(): void {
    released += 1;
  }

  @OnJob('calls.per-job')
  run(): Promise<void> {
    seen.push({ instance: this._instance, language: callLanguage.given });
    return Promise.resolve();
  }
}

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  queues.$testReset();
  seen.length = 0;
  made = 0;
  released = 0;
});

/** Starts an application with `classes` on a fresh memory queue. */
async function start(isBaggageTrusted: boolean, ...classes: AnyClass[]) {
  const queue = QueueMemory.create().configure({ isBaggageTrusted }).attach();
  const lifecycle = testTool.lifecycle([QueueHost, ...classes]);
  onTestFinished(async () => {
    await lifecycle.stop();
  });
  await lifecycle.start();
  return queue;
}

describe('a job through a worker of the application', () => {
  test('[queue-t319] a worker of the call scope gets one instance per job', async () => {
    const queue = await start(false, PerJobWorker);
    await queue.add('calls.per-job', { data: {} });
    await queue.add('calls.per-job', { data: {} });
    await queue.add('calls.per-job', { data: {} });
    await testTool.until(() => seen.length === 3);
    testMatch.same(new Set(seen.map((s) => s.instance)).size, 3);
    await testTool.until(() => released === 3);
  });

  test('[queue-t320] the language of the call that adds a job is the language of the job, when the baggage is trusted', async () => {
    const queue = await start(true, PerJobWorker);
    await asl.run('test', async () => {
      callLanguage.set('tr');
      await queue.add('calls.per-job', { data: {} });
    });
    await testTool.until(() => seen.length === 1);
    assert.equal(seen[0]?.language, 'tr');
  });
});
