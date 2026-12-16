import { DeveloperError } from '@leyyo/core';
import {
  QueueBase,
  type JobInfo,
  type Processor,
  type WireJob,
  type WireProcessor,
} from './base.ts';

/**
 * What `queues.get(name)` answers in an isolated worker for a connection the worker did not
 * attach (common-1683): the worker's pool is its own, so a connection taken by hand
 * (`queues.get('jobs').add(...)`) would need its setup in the worker too. The stub opens nothing;
 * its adds (`add`, `addMany`, `addFlow`) and its calls on jobs (`listFailed`, `retryFailed`,
 * `removeFailed`, `findJob`, `cancel`) go to the main thread's connection of the same name through
 * the relays of `QueueHost`, which checks them there and answers what that connection answers.
 * It says it can do everything (`hasFailedJobs`, `hasFlows`, ...): the main thread's connection
 * refuses what its driver cannot, with its own error. What only an open connection does (`native`,
 * `connect`, `ping`, `process`) is a developer error (`leyyo.queue.relayed-connection`).
 * @internal
 */
export class QueueRelayStub extends QueueBase<never> {
  override readonly hasKeyWindows: boolean = true;
  override readonly hasDebounce: boolean = true;
  override readonly hasGroups: boolean = true;
  override readonly hasRateLimit: boolean = true;
  override readonly hasFailedJobs: boolean = true;
  override readonly hasFlows: boolean = true;
  override readonly hasCancel: boolean = true;

  /**
   * The stub of the connection `name` (`main` without one).
   * @throws {DeveloperError} `leyyo.queue.invalid-name` for a name that is not kebab-case.
   */
  constructor(name: string | undefined) {
    super('relay', name, { options: {} });
  }

  /**
   * Never: the connection is open only on the main thread.
   * @throws {DeveloperError} `leyyo.queue.relayed-connection`.
   */
  get native(): never {
    throw this._refuse('native');
  }

  /** Always `false`: the stub opens nothing. */
  readonly isConnected: boolean = false;

  /**
   * Never: a worker of a queue runs on the main thread.
   * @throws {DeveloperError} `leyyo.queue.relayed-connection`.
   */
  override process(): Promise<Processor> {
    return Promise.reject(this._refuse('process'));
  }

  protected open(): Promise<void> {
    return Promise.reject(this._refuse('connect'));
  }

  protected sendPing(): Promise<void> {
    return Promise.reject(this._refuse('ping'));
  }

  // Never reached: `addMany` relays before it writes the jobs.
  protected enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    return Promise.reject(this._refuse('add', { queueName: queue, jobs: jobs.length }));
  }

  // Never reached: `findJob` relays before it reads the job.
  protected readJob(queue: string, id: string): Promise<JobInfo | undefined> {
    return Promise.reject(this._refuse('findJob', { queueName: queue, id }));
  }

  protected work(): Promise<WireProcessor> {
    return Promise.reject(this._refuse('process'));
  }

  protected disconnect(): Promise<void> {
    return Promise.resolve();
  }

  /** The developer error of a call only an open connection makes. */
  private _refuse(call: string, details: Record<string, unknown> = {}): DeveloperError {
    return new DeveloperError(
      'leyyo.queue.relayed-connection',
      `The queue connection ${this.name} is open only on the main thread, so ${call} cannot run in an isolated worker`,
      {
        ...details,
        connection: this.name,
        driver: this.tech,
        call,
        hint: 'An isolated worker opens no queue connection: queues.get(...) answers a stub there whose adds and calls on jobs go to the main thread; a client, an open and a worker of a queue exist only on the main thread.',
        fix: `Make ${call} on the main thread (outside the @Isolated() class), or use what the stub relays: add, addMany, addFlow, listFailed, retryFailed, removeFailed, findJob, cancel.`,
      },
    );
  }
}
