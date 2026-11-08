import { testResets } from '@leyyo/core';

/** A counter of `@leyyo/app-infra`, as far as the queue uses it. */
interface MetricCounter {
  inc(labels: Readonly<Record<string, string>>, value?: number): void;
}

/** A histogram of `@leyyo/app-infra`, as far as the queue uses it. */
interface MetricHistogram {
  observe(labels: Readonly<Record<string, string>>, value: number): void;
}

/** The part of `metrics` of `@leyyo/app-infra` the queue needs. */
export interface MetricFactory {
  createCounter(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricCounter;
  createHistogram(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricHistogram;
}

/**
 * How one try of a job ended: done, failed with a try left (`retried`), or failed for good
 * (`failed`: the last try, or a failure no try will fix).
 */
export type JobResult = 'completed' | 'retried' | 'failed';

/**
 * The Prometheus metrics of the queues. Nothing is measured until the host attaches them, which
 * it does only when the application has imported `@leyyo/app-infra`.
 */
export interface QueueMetrics {
  /** Creates the metrics once; later calls do nothing. */
  attach(factory: MetricFactory): void;
  /** Counts jobs added to a queue. */
  added(connection: string, queue: string, count: number): void;
  /** Counts a try of a job by how it ended, and how long its handler ran. */
  processed(connection: string, queue: string, result: JobResult, seconds: number): void;
  /** Only for tests: forgets the metrics, so another factory can be attached. */
  $testReset(): void;
}

class QueueMetricsImpl implements QueueMetrics {
  private _added: MetricCounter | undefined;
  private _processed: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  attach(factory: MetricFactory): void {
    if (this._added !== undefined) {
      return;
    }
    this._added = factory.createCounter({
      name: 'queue_jobs_added_total',
      help: 'Jobs added to a queue',
      labelNames: ['connection', 'queue'],
    });
    this._processed = factory.createCounter({
      name: 'queue_jobs_processed_total',
      help: 'Tries of jobs, by how they ended',
      labelNames: ['connection', 'queue', 'result'],
    });
    this._duration = factory.createHistogram({
      name: 'queue_job_duration_seconds',
      help: 'How long the handler of one try of a job ran',
      labelNames: ['connection', 'queue'],
    });
  }

  added(connection: string, queue: string, count: number): void {
    this._added?.inc({ connection, queue }, count);
  }

  processed(connection: string, queue: string, result: JobResult, seconds: number): void {
    this._processed?.inc({ connection, queue, result });
    this._duration?.observe({ connection, queue }, seconds);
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
