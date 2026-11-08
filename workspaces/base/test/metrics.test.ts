import { afterEach, describe, expect, it } from 'vitest';
import { config } from '@leyyo/core';
import { MetricsService } from '@leyyo/app-infra';
import { queueMetrics, queues } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(() => {
  queueMetrics.$testReset();
  queues.$testReset();
  config.$testReset();
});

describe('[9.1] metrics', () => {
  it('[9.1.1] added jobs are counted, and every try by how it ended', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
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
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(calls).toBe(3);
    const text = await service.render();
    const labels = 'connection="main",queue="emails.send-welcome"';
    expect(text).toContain(`queue_jobs_added_total{${labels}} 2`);
    expect(text).toContain(`queue_jobs_processed_total{${labels},result="retried"} 1`);
    expect(text).toContain(`queue_jobs_processed_total{${labels},result="completed"} 1`);
    expect(text).toContain(`queue_jobs_processed_total{${labels},result="failed"} 1`);
    expect(text).toContain(`queue_job_duration_seconds_count{${labels}} 3`);
    await queue.close();
  });
});
