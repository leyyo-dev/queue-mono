import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { MetricsService } from '@leyyo/app-infra';
import { queueMetrics, queues } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(() => {
  queueMetrics.$testReset();
  queues.$testReset();
  config.$testReset();
});

describe('[9.1] metrics', () => {
  test('[9.1.1] added jobs are counted, and every try by how it ended', async () => {
    config.load({ sources: [testTool.source()] });
    const service = new MetricsService();
    queueMetrics.attach(service);
    queueMetrics.attach(service);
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
    const text = await service.render();
    const labels = 'connection="main",queue="emails.send-welcome"';
    assert.ok(text.includes(`queue_jobs_added_total{${labels}} 2`));
    assert.ok(text.includes(`queue_jobs_processed_total{${labels},result="retried"} 1`));
    assert.ok(text.includes(`queue_jobs_processed_total{${labels},result="completed"} 1`));
    assert.ok(text.includes(`queue_jobs_processed_total{${labels},result="failed"} 1`));
    assert.ok(text.includes(`queue_job_duration_seconds_count{${labels}} 3`));
    await queue.close();
  });
});
