import {
  metricFactory,
  testResets,
  type MetricCounter,
  type MetricGauge,
  type MetricHistogram,
} from '@leyyo/core';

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
  /**
   * Counts a job dropped as a second copy of an event a job of its queue finished or runs
   * (`eventWindowMs`, outbox-65); its handler did not run, so it is no try.
   */
  duplicate(connection: string, queue: string): void;
  /**
   * Counts a job taken after its deadline (`deadline` of `add`): it is not run and fails for good;
   * its handler did not run, so it is no try.
   */
  expired(connection: string, queue: string): void;
  /** Sets the jobs waiting in a queue, as read at the health check (`QueueBase.workers`). */
  waiting(connection: string, queue: string, jobs: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class QueueMetricsImpl implements QueueMetrics {
  private _added: MetricCounter | undefined;
  private _processed: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;
  private _waiting: MetricGauge | undefined;
  private _duplicate: MetricCounter | undefined;
  private _expired: MetricCounter | undefined;
  /** The value each gauge of waiting jobs holds: a gauge of the core only goes up and down. */
  private readonly _waitingValues = new Map<string, number>();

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

  duplicate(connection: string, queue: string): void {
    this._duplicate ??= metricFactory.createCounter({
      name: 'queue_jobs_duplicate_total',
      help: 'Jobs dropped as a second copy of an event already finished or running',
      labelNames: ['connection', 'queue'],
    });
    this._duplicate.inc({ connection, queue });
  }

  expired(connection: string, queue: string): void {
    this._expired ??= metricFactory.createCounter({
      name: 'queue_jobs_expired_total',
      help: 'Jobs taken after their deadline, which are not run and fail for good',
      labelNames: ['connection', 'queue'],
    });
    this._expired.inc({ connection, queue });
  }

  waiting(connection: string, queue: string, jobs: number): void {
    this._waiting ??= metricFactory.createGauge({
      name: 'queue_jobs_waiting',
      help: 'Jobs waiting in a queue, as read at the last health check',
      labelNames: ['connection', 'queue'],
    });
    const key = `${connection}\u0000${queue}`;
    const before = this._waitingValues.get(key);
    const delta = jobs - (before ?? 0);
    this._waitingValues.set(key, jobs);
    if (delta > 0) {
      this._waiting.inc({ connection, queue }, delta);
    } else if (delta < 0) {
      this._waiting.dec({ connection, queue }, -delta);
    } else if (before === undefined) {
      // The first read of 0 writes the sample too, so the series exists (nvl-t767).
      this._waiting.inc({ connection, queue }, 0);
    }
  }

  $testReset(): void {
    this._waiting = undefined;
    this._waitingValues.clear();
    this._added = undefined;
    this._duplicate = undefined;
    this._expired = undefined;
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
