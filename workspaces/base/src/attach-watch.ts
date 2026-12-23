import { testResets } from '@leyyo/core';
import type { QueueBase } from './base.ts';

/**
 * Tells the host of the connections attached after it opened the others (inside a bootstrap hook
 * that runs after it, or while the application runs), so they join the lifecycle too (record-39).
 * Internal to `@leyyo/queue`.
 */
export interface QueueAttachWatch {
  /** Sets who is told of every connection attached from now on; the host, once it took its list. */
  watch(listener: (queue: QueueBase) => void): void;
  /** Ends the watch; the host at shutdown. */
  unwatch(): void;
  /** Tells the listener of an attached connection; the pool calls it. Nothing without a listener. */
  added(queue: QueueBase): void;
}

class QueueAttachWatchImpl implements QueueAttachWatch {
  private _listener: ((queue: QueueBase) => void) | undefined;

  watch(listener: (queue: QueueBase) => void): void {
    this._listener = listener;
  }

  unwatch(): void {
    this._listener = undefined;
  }

  added(queue: QueueBase): void {
    this._listener?.(queue);
  }
}

/** The watch of the connections attached after `QueueHost` started. */
export const queueAttachWatch: QueueAttachWatch = new QueueAttachWatchImpl();

// Back to the start in a test: a host of an earlier test never opens what a later one attaches.
testResets.register('leyyo.queue.attach-watch', () => {
  queueAttachWatch.unwatch();
});
