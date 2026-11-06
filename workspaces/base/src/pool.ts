import { DeveloperError, stereotypes } from '@leyyo/core';
import type { Queue } from './queue.ts';

declare module '@leyyo/core' {
  interface StereotypeMap {
    queue: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('queue')) {
  stereotypes.define('queue', {
    description: 'A connection to a job queue system; the driver is its sub-kind',
  });
}

/** The queue connections of the process, by name. */
export interface QueuePool {
  /**
   * The connection of the name (`default` when none is given).
   * @throws {DeveloperError} `leyyo.queue.not-found` when there is none.
   */
  get(name?: string): Queue;
  /** The connection of the name, or `undefined`. */
  find(name?: string): Queue | undefined;
  /** Every connection, in the order they were attached. */
  list(): Queue[];
  /** Only for tests: forgets every connection and setup without closing them. */
  $testReset(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
export class QueuePoolImpl implements QueuePool {
  private readonly _connections = new Map<string, Queue>();
  private readonly _pending = new Set<object>();

  get(name = 'default'): Queue {
    const found = this._connections.get(name);
    if (found === undefined) {
      throw new DeveloperError('leyyo.queue.not-found', 'No queue connection of this name', {
        name,
      });
    }
    return found;
  }

  find(name = 'default'): Queue | undefined {
    return this._connections.get(name);
  }

  list(): Queue[] {
    return [...this._connections.values()];
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
  }

  /** Remembers a setup until it is attached. */
  track(setup: object): void {
    this._pending.add(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.queue.duplicate-name`.
   */
  add(setup: object, connection: Queue): void {
    this._pending.delete(setup);
    if (this._connections.has(connection.name)) {
      throw new DeveloperError(
        'leyyo.queue.duplicate-name',
        'A queue connection of this name is already attached',
        { name: connection.name },
      );
    }
    this._connections.set(connection.name, connection);
    stereotypes.$leyyo.mark(connection, 'queue', { sub: connection.tech });
  }

  /**
   * Stops the start when a setup was created and never attached.
   * @throws {DeveloperError} `leyyo.queue.not-attached`.
   */
  verify(): void {
    if (this._pending.size > 0) {
      throw new DeveloperError(
        'leyyo.queue.not-attached',
        'A queue setup was created but never attached',
        { count: this._pending.size },
      );
    }
  }
}

/** The queue connections of the process: `queues.get('main')`. */
export const queues: QueuePool = new QueuePoolImpl();
