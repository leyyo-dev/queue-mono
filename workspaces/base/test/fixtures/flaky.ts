// A memory queue that can fail to open, for the tests of this package.
import { QueueSetup } from '@leyyo/queue';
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
