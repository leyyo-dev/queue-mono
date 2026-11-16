import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, testResets, type MetricLabels } from '@leyyo/core';
import { testTool, type RecordingInfra } from '@leyyo/core/testing';
import { queueMetrics, queues } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(async () => {
  queueMetrics.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** The sum of what `name` measured under exactly `labels`, and how many measurements it took. */
function measured(
  infra: RecordingInfra,
  name: string,
  labels: MetricLabels,
): { sum: number; count: number } {
  const calls = (infra.metrics.get(name)?.calls ?? []).filter(
    (c) =>
      Object.keys(c.labels).length === Object.keys(labels).length &&
      Object.entries(labels).every(([k, v]) => c.labels[k] === v),
  );
  return { sum: calls.reduce((total, c) => total + c.value, 0), count: calls.length };
}

describe('[9.1] metrics', () => {
  test('[9.1.1] added jobs are counted, and every try by how it ended', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const queue = QueueMemory.create('main').configure({}).attach();
    await queue.connect();
    let calls = 0;
    await queue.process<string>({
      queue: 'emails.send-welcome',
      handler: (job) => {
        calls++;
        return job.data === 'flaky' && job.attempt === 1
          ? Promise.reject(new Error('once'))
          : job.data === 'broken'
            ? Promise.reject(new Error('always'))
            : Promise.resolve();
      },
    });
    await queue.addMany('emails.send-welcome', [
      { data: 'flaky', retries: 1, retryDelayMs: 0 },
      { data: 'broken', retries: 0 },
    ]);
    await testTool.settle(50);
    assert.equal(calls, 3);
    const labels = { connection: 'main', queue: 'emails.send-welcome' };
    assert.equal(measured(infra, 'queue_jobs_added_total', labels).sum, 2);
    for (const result of ['retried', 'completed', 'failed']) {
      assert.equal(measured(infra, 'queue_jobs_processed_total', { ...labels, result }).sum, 1);
    }
    assert.equal(measured(infra, 'queue_job_duration_seconds', labels).count, 3);
    await queue.close();
  });
});
