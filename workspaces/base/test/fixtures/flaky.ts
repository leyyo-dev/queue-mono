// A memory queue that can fail to open, for the tests of this package.
import {
  QueueSetup,
  QueueUnavailableError,
  type WireJob,
  type WireProcessOptions,
  type WireProcessor,
} from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

/**
 * A memory queue whose open fails while `failOpen` is set, and whose pings, adds and processors
 * fail while `isDropped` is set, like a server cut off after it opened.
 */
export class FlakyQueue extends QueueMemory {
  failOpen: Error | undefined;
  isDropped = false;
  /** The error its processors fail to start with while set (another than `isDropped`'s). */
  failWork: Error | undefined;
  /** Holds the next open until it settles, so first operations surely meet while it opens. */
  openGate: Promise<void> | undefined;

  /** The setup of a flaky queue. */
  static flaky(name?: string): QueueSetup<FlakyQueue, QueueMemoryOptions> {
    return new QueueSetup<FlakyQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new FlakyQueue(n, settings),
      undefined,
    );
  }

  protected override async open(): Promise<void> {
    if (this.failOpen !== undefined) {
      throw this.failOpen;
    }
    const gate = this.openGate;
    this.openGate = undefined;
    await gate;
    return super.open();
  }

  protected override sendPing(): Promise<void> {
    return this.isDropped ? this._dropped('ping') : super.sendPing();
  }

  protected override enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    return this.isDropped ? this._dropped('add') : super.enqueue(queue, jobs);
  }

  protected override work(options: WireProcessOptions): Promise<WireProcessor> {
    if (this.failWork !== undefined) {
      return Promise.reject(this.failWork);
    }
    return this.isDropped ? this._dropped('process') : super.work(options);
  }

  private _dropped(op: string): Promise<never> {
    return Promise.reject(
      new QueueUnavailableError({ connection: this.name, driver: this.tech, op }),
    );
  }
}

/** A memory queue whose jobs carry `lease` as their `leaseLost` signal, as a driver that loses it. */
export class LeasedQueue extends QueueMemory {
  readonly lease = new AbortController();
  /** Whether `lease` aborts because the worker stops, as a driver that is forced to stop. */
  isStopped = false;

  /** The setup of a leased queue. */
  static leased(name?: string): QueueSetup<LeasedQueue, QueueMemoryOptions> {
    return new QueueSetup<LeasedQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new LeasedQueue(n, settings),
      undefined,
    );
  }

  protected override work(options: WireProcessOptions): Promise<WireProcessor> {
    return super.work({
      ...options,
      onJob: (job) =>
        options.onJob({
          ...job,
          leaseLost: this.lease.signal,
          isLeaseStopped: () => this.isStopped,
        }),
    });
  }
}

/** A memory queue that counts its opens and the processors it runs. */
export class CountingQueue extends QueueMemory {
  /** Opens begun. */
  opensBegun = 0;
  /** Processors started and not stopped. */
  running = 0;

  /** The setup of a counting queue. */
  static counting(name?: string): QueueSetup<CountingQueue, QueueMemoryOptions> {
    return new QueueSetup<CountingQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new CountingQueue(n, settings),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    this.opensBegun++;
    return super.open();
  }

  protected override async work(options: WireProcessOptions): Promise<WireProcessor> {
    const processor = await super.work(options);
    this.running++;
    return {
      ...processor,
      stop: async (signal) => {
        this.running--;
        await processor.stop(signal);
      },
    };
  }
}
