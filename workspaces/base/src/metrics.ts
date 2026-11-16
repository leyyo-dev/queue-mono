import { metricFactory, testResets, type MetricCounter, type MetricHistogram } from '@leyyo/core';

/**
 * How one try of a job ended: done, failed with a try left (`retried`), or failed for good
 * (`failed`: the last try, or a failure no try will fix).
 */
export type JobResult = 'completed' | 'retried' | 'failed';

/**
 * The Prometheus metrics of the queues, created through `metricFactory` of `@leyyo/core` at their
 * first use. Nothing is measured until the application plugs a metrics package into the core.
 */
export interface QueueMetrics {
  /** Counts jobs added to a queue. */
  added(connection: string, queue: string, count: number): void;
  /** Counts a try of a job by how it ended, and how long its handler ran. */
  processed(connection: string, queue: string, result: JobResult, seconds: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class QueueMetricsImpl implements QueueMetrics {
  private _added: MetricCounter | undefined;
  private _processed: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  added(connection: string, queue: string, count: number): void {
    this._added ??= metricFactory.createCounter({
      name: 'queue_jobs_added_total',
      help: 'Jobs added to a queue',
      labelNames: ['connection', 'queue'],
    });
    this._added.inc({ connection, queue }, count);
  }

  processed(connection: string, queue: string, result: JobResult, seconds: number): void {
    this._processed ??= metricFactory.createCounter({
      name: 'queue_jobs_processed_total',
      help: 'Tries of jobs, by how they ended',
      labelNames: ['connection', 'queue', 'result'],
    });
    this._processed.inc({ connection, queue, result });
    this._duration ??= metricFactory.createHistogram({
      name: 'queue_job_duration_seconds',
      help: 'How long the handler of one try of a job ran',
      labelNames: ['connection', 'queue'],
    });
    this._duration.observe({ connection, queue }, seconds);
  }

  $testReset(): void {
    this._added = undefined;
    this._processed = undefined;
    this._duration = undefined;
  }
}

/** The metrics of the queues of the process. */
export const queueMetrics: QueueMetrics = new QueueMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.queue.metrics', () => {
  queueMetrics.$testReset();
});
