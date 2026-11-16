// A memory queue that can fail to open, for the tests of this package.
import { QueueSetup, type WireProcessOptions, type WireProcessor } from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

/** A memory queue whose open fails while `failOpen` is set. */
export class FlakyQueue extends QueueMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky queue. */
  static flaky(name?: string): QueueSetup<FlakyQueue, QueueMemoryOptions> {
    return new QueueSetup<FlakyQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new FlakyQueue(n, settings),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}

/** A memory queue whose jobs carry `lease` as their `leaseLost` signal, as a driver that loses it. */
export class LeasedQueue extends QueueMemory {
  readonly lease = new AbortController();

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
      onJob: (job) => options.onJob({ ...job, leaseLost: this.lease.signal }),
    });
  }
}
