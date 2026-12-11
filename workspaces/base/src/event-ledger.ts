/**
 * What a connection remembers of the events its workers ran (outbox-65): a job whose `event-id`
 * header names an event a job of its queue finished within `eventWindowMs` is dropped, so a job
 * that the outbox's relay added twice (its row's delete failed, another pod sent it again after the
 * lease) runs once. A driver keeps it on its own server where it can (`QueueBase.eventLedger`):
 * BullMQ a Redis key with a time to live, pg-boss a table in its schema; the others keep it in the
 * memory of the process.
 */
export interface EventLedger {
  /**
   * Claims the event of a job before its handler runs, for `holdMs` from now. Answers `true` when
   * no job of the queue finished the event within the window and no other job holds it, also when
   * this job (`jobId`) holds it from an earlier try; `false` otherwise, and the job is dropped.
   */
  claim(queue: string, eventId: string, jobId: string, holdMs: number): Promise<boolean>;
  /** Marks the event finished for `windowMs` from now, once the handler of a job succeeded. */
  finish(queue: string, eventId: string, windowMs: number): Promise<void>;
}

/** The most events the memory ledger keeps; past it the oldest is forgotten (`prd.6.1`). */
const MAX_MEMORY_EVENTS = 100_000;

/** An event the memory ledger keeps: the job that holds it, or none once it finished. */
interface MemoryEvent {
  readonly holder: string | undefined;
  readonly expiresAt: number;
}

/**
 * The ledger in the memory of the process: the default of a driver without one on its server
 * (the memory queue, SQS, QStash), so it drops a second copy only when the same pod takes it.
 * Bounded to `MAX_MEMORY_EVENTS`, the oldest forgotten first.
 */
class MemoryEventLedger implements EventLedger {
  private readonly _events = new Map<string, MemoryEvent>();

  claim(queue: string, eventId: string, jobId: string, holdMs: number): Promise<boolean> {
    const key = this._keyOf(queue, eventId);
    const now = Date.now();
    const found = this._events.get(key);
    if (found !== undefined && found.expiresAt > now && found.holder !== jobId) {
      return Promise.resolve(false);
    }
    this._set(key, { holder: jobId, expiresAt: now + holdMs });
    return Promise.resolve(true);
  }

  finish(queue: string, eventId: string, windowMs: number): Promise<void> {
    this._set(this._keyOf(queue, eventId), { holder: undefined, expiresAt: Date.now() + windowMs });
    return Promise.resolve();
  }

  private _keyOf(queue: string, eventId: string): string {
    return `${queue}\u0000${eventId}`;
  }

  /** Sets an event as the newest; forgets the oldest past the bound. */
  private _set(key: string, event: MemoryEvent): void {
    this._events.delete(key);
    this._events.set(key, event);
    if (this._events.size > MAX_MEMORY_EVENTS) {
      const oldest = this._events.keys().next();
      if (oldest.done !== true) {
        this._events.delete(oldest.value);
      }
    }
  }
}

/** A new memory ledger, one per connection: its events are never shared with another. */
export function createMemoryEventLedger(): EventLedger {
  return new MemoryEventLedger();
}
