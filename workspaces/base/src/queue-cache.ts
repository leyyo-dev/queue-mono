import { logger } from '@leyyo/core';

/**
 * What a queue connection keeps per queue (a queue it created, an SQS URL, a BullMQ queue, a
 * producer marker), with a bound (`prd.6.1`): at most `maxQueues` of the connection's options, the
 * least recently used evicted first. Queues per tenant would otherwise grow it, and the clients it
 * holds, for the life of the pod. An evicted entry is made again on its next use.
 */
export interface QueueCache<V> {
  /** The number of entries. */
  readonly size: number;
  /** The entry of a queue, marked as used; `undefined` when there is none. */
  get(queue: string): V | undefined;
  /** Whether a queue has an entry; marks it as used. */
  has(queue: string): boolean;
  /**
   * Keeps the entry of a queue; when the cache is full, the least recently used one is evicted
   * first, and released (`onEvict` of `QueueBase.queueCache`).
   */
  set(queue: string, value: V): void;
  /** Removes the entry of a queue without releasing it. */
  delete(queue: string): void;
  /** Removes every entry without releasing them, and answers them, for the caller to release. */
  clear(): V[];
  /** Every queue with its entry, least recently used first; marks none as used. */
  entries(): [queue: string, value: V][];
}

const log = logger.named('leyyo.queue.QueueCache');

/** A `QueueCache` on a `Map`, which keeps its keys in the order they were set. */
export class QueueCacheImpl<V> implements QueueCache<V> {
  private readonly _items = new Map<string, V>();
  private _isFullTold = false;

  /**
   * @param _context the connection and what is cached, for the logs.
   * @param _context.queue the name of the connection.
   * @param _context.cache what is cached (`senders`).
   * @param _max the most entries, read when one is added (the options are read after the load).
   * @param _onEvict releases an evicted entry (closes a sender); its failure is logged.
   */
  constructor(
    private readonly _context: { readonly queue: string; readonly cache: string },
    private readonly _max: () => number,
    private readonly _onEvict?: (value: V, queue: string) => Promise<void> | void,
  ) {}

  get size(): number {
    return this._items.size;
  }

  get(queue: string): V | undefined {
    const value = this._items.get(queue);
    if (value !== undefined) {
      // Set again at the end, so the first key is always the least recently used.
      this._items.delete(queue);
      this._items.set(queue, value);
    }
    return value;
  }

  has(queue: string): boolean {
    return this.get(queue) !== undefined;
  }

  set(queue: string, value: V): void {
    this._items.delete(queue);
    const max = this._max();
    while (this._items.size >= max) {
      const oldest = this._items.entries().next().value;
      if (oldest === undefined) {
        break;
      }
      this._items.delete(oldest[0]);
      this._evict(oldest[1], oldest[0], max);
    }
    this._items.set(queue, value);
  }

  delete(queue: string): void {
    this._items.delete(queue);
  }

  entries(): [queue: string, value: V][] {
    return [...this._items];
  }

  clear(): V[] {
    const values = [...this._items.values()];
    this._items.clear();
    return values;
  }

  /** Releases an evicted entry; the first eviction is a warning, the next ones are debug lines. */
  private _evict(value: V, queue: string, max: number): void {
    if (this._isFullTold) {
      log.debug('a queue left a full cache', { ...this._context, max });
    } else {
      this._isFullTold = true;
      log.warn('a cache of queues is full; the least recently used ones are evicted', {
        ...this._context,
        max,
        hint: 'An evicted queue is made again on its next use; raise maxQueues when many queues are used all the time.',
      });
    }
    if (this._onEvict === undefined) {
      return;
    }
    Promise.resolve()
      .then(() => this._onEvict?.(value, queue))
      .catch((e: unknown) => {
        log.warn('an evicted client of a queue could not be released', e, this._context);
      });
  }
}
