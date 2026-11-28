import { isolated, type MessagingTarget } from '@leyyo/core';
import type { AddInput, FlowJobInput, QueueBase } from './base.ts';

/** The name of the queue's relay (`isolated.relay` of `@leyyo/core`). */
const RELAY_NAME = 'leyyo.queue.add';

/** An add of an isolated worker, as it crosses to the main thread. */
type RelayedAdd =
  | {
      readonly op: 'add';
      /** The connection; `main` when left out. */
      readonly connection: string | undefined;
      readonly queue: MessagingTarget;
      readonly inputs: readonly AddInput[];
    }
  | {
      readonly op: 'flow';
      readonly connection: string | undefined;
      readonly jobs: readonly FlowJobInput[];
    };

/**
 * The adds of an isolated worker (common-1463): a worker opens no queue connection of its own;
 * each add goes to the main thread as a message (`isolated.relay` of `@leyyo/core`), which adds
 * the jobs on its open connection of the same name, in the context of the call (its correlation
 * id, trace and propagated fields go into the headers there), and answers their ids or its error.
 * @internal
 */
export interface QueueRelay {
  /** Whether adds are relayed: this thread is an isolated worker. */
  readonly isActive: boolean;
  /**
   * Sends an add to the main thread and answers the ids of the jobs. The data crosses as the JSON
   * the connection would send.
   * @throws {BaseError} The error of the add on the main thread, revived as its class.
   */
  add(
    connection: string | undefined,
    queue: MessagingTarget,
    inputs: readonly AddInput[],
  ): Promise<string[]>;
  /**
   * Sends the jobs of a flow to the main thread and answers their ids by ref.
   * @throws {BaseError} The error of the add on the main thread, revived as its class.
   */
  addFlow(
    connection: string | undefined,
    jobs: readonly FlowJobInput[],
  ): Promise<Record<string, string>>;
  /**
   * Registers the main thread's side, adding on the connection `find` answers; `QueueHost` does
   * it at bootstrap and removes it at shutdown with the function answered.
   */
  serve(find: (name: string | undefined) => QueueBase): () => void;
}

class QueueRelayImpl implements QueueRelay {
  private _find: ((name: string | undefined) => QueueBase) | undefined;

  get isActive(): boolean {
    return isolated.isWorker;
  }

  async add(
    connection: string | undefined,
    queue: MessagingTarget,
    inputs: readonly AddInput[],
  ): Promise<string[]> {
    const call: RelayedAdd = {
      op: 'add',
      connection,
      queue,
      inputs: inputs.map((i) => ({ ...i, data: this._json(i.data) })),
    };
    // The main thread answers the ids of `addMany`.
    return (await isolated.relay.call(RELAY_NAME, call)) as string[];
  }

  async addFlow(
    connection: string | undefined,
    jobs: readonly FlowJobInput[],
  ): Promise<Record<string, string>> {
    const call: RelayedAdd = {
      op: 'flow',
      connection,
      jobs: jobs.map((j) => ({ ...j, data: this._json(j.data) })),
    };
    // The main thread answers the ids of `addFlow`.
    return (await isolated.relay.call(RELAY_NAME, call)) as Record<string, string>;
  }

  serve(find: (name: string | undefined) => QueueBase): () => void {
    this._find = find;
    return isolated.relay.register(RELAY_NAME, this._handle);
  }

  /** The main thread's side: one function, so a second host registers the same handler. */
  private readonly _handle = (payload: unknown): Promise<unknown> => {
    // The payload is the worker's own `RelayedAdd`.
    const call = payload as RelayedAdd;
    const queue = (this._find as (name: string | undefined) => QueueBase)(call.connection);
    return call.op === 'add' ? queue.addMany(call.queue, call.inputs) : queue.addFlow(call.jobs);
  };

  /** The data as the JSON the connection writes, parsed again: what crosses is what would be sent. */
  private _json(data: unknown): unknown {
    // JSON has no text for these (the connection would send none either); the rest round-trips.
    if (data === undefined || typeof data === 'function' || typeof data === 'symbol') {
      return undefined;
    }
    return JSON.parse(JSON.stringify(data)) as unknown;
  }
}

/**
 * The relay of the queue's adds.
 * @internal
 */
export const queueRelay: QueueRelay = new QueueRelayImpl();
