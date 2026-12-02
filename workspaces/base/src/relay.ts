import { isolated, type MessagingTarget } from '@leyyo/core';
import type {
  AddInput,
  FailedJobPage,
  FailedJobQuery,
  FlowJobInput,
  JobInfo,
  QueueBase,
} from './base.ts';

/** The name of the queue's relay of adds (`isolated.relay` of `@leyyo/core`). */
const RELAY_NAME = 'leyyo.queue.add';

/** The names of the relays of the calls on jobs that are no add (common-1683). */
const RELAY_NAMES = {
  listFailed: 'leyyo.queue.list-failed',
  retryFailed: 'leyyo.queue.retry-failed',
  removeFailed: 'leyyo.queue.remove-failed',
  findJob: 'leyyo.queue.find-job',
  cancel: 'leyyo.queue.cancel',
} as const;

/** A call of an isolated worker on the jobs of a queue, as it crosses to the main thread. */
interface RelayedJobCall {
  /** The connection; `main` when left out. */
  readonly connection: string | undefined;
  readonly queue: MessagingTarget;
}

/** A `listFailed` of an isolated worker. */
interface RelayedListFailed extends RelayedJobCall {
  readonly query: FailedJobQuery;
}

/** A `retryFailed` or `removeFailed` of an isolated worker. */
interface RelayedFailedIds extends RelayedJobCall {
  readonly ids: readonly string[];
}

/** A `findJob` or `cancel` of an isolated worker. */
interface RelayedJobId extends RelayedJobCall {
  readonly id: string;
}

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
 * The calls of an isolated worker on its queues (common-1463, common-1683): a worker opens no
 * queue connection of its own; each add, and each call on failed jobs, on a job's state or on a
 * job's cancel, goes to the main thread as a message (`isolated.relay` of `@leyyo/core`), which
 * makes it on its open connection of the same name, in the context of the call (an add's headers
 * carry its correlation id, trace and propagated fields), and answers its result or its error.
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
   * Sends a `listFailed` to the main thread and answers its page.
   * @throws {BaseError} The error of the call on the main thread, revived as its class.
   */
  listFailed(
    connection: string | undefined,
    queue: MessagingTarget,
    query: FailedJobQuery,
  ): Promise<FailedJobPage>;
  /**
   * Sends a `retryFailed` to the main thread.
   * @throws {BaseError} The error of the call on the main thread, revived as its class.
   */
  retryFailed(
    connection: string | undefined,
    queue: MessagingTarget,
    ids: readonly string[],
  ): Promise<void>;
  /**
   * Sends a `removeFailed` to the main thread.
   * @throws {BaseError} The error of the call on the main thread, revived as its class.
   */
  removeFailed(
    connection: string | undefined,
    queue: MessagingTarget,
    ids: readonly string[],
  ): Promise<void>;
  /**
   * Sends a `findJob` to the main thread and answers what it knows of the job, or `undefined`.
   * @throws {BaseError} The error of the call on the main thread, revived as its class.
   */
  findJob(
    connection: string | undefined,
    queue: MessagingTarget,
    id: string,
  ): Promise<JobInfo | undefined>;
  /**
   * Sends a `cancel` to the main thread and answers whether the job was removed.
   * @throws {BaseError} The error of the call on the main thread, revived as its class.
   */
  cancel(connection: string | undefined, queue: MessagingTarget, id: string): Promise<boolean>;
  /**
   * Registers the main thread's side of every relay of the queue (`leyyo.queue.add`,
   * `leyyo.queue.list-failed`, `leyyo.queue.retry-failed`, `leyyo.queue.remove-failed`,
   * `leyyo.queue.find-job`, `leyyo.queue.cancel`), calling the connection `find` answers;
   * `QueueHost` does it at bootstrap and removes them at shutdown with the function answered.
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

  async listFailed(
    connection: string | undefined,
    queue: MessagingTarget,
    query: FailedJobQuery,
  ): Promise<FailedJobPage> {
    const call: RelayedListFailed = { connection, queue, query: { ...query } };
    // The main thread answers the page of `listFailed`.
    return (await isolated.relay.call(RELAY_NAMES.listFailed, call)) as FailedJobPage;
  }

  async retryFailed(
    connection: string | undefined,
    queue: MessagingTarget,
    ids: readonly string[],
  ): Promise<void> {
    const call: RelayedFailedIds = { connection, queue, ids: [...ids] };
    await isolated.relay.call(RELAY_NAMES.retryFailed, call);
  }

  async removeFailed(
    connection: string | undefined,
    queue: MessagingTarget,
    ids: readonly string[],
  ): Promise<void> {
    const call: RelayedFailedIds = { connection, queue, ids: [...ids] };
    await isolated.relay.call(RELAY_NAMES.removeFailed, call);
  }

  async findJob(
    connection: string | undefined,
    queue: MessagingTarget,
    id: string,
  ): Promise<JobInfo | undefined> {
    const call: RelayedJobId = { connection, queue, id };
    // The main thread answers the info of `findJob`, or `undefined`.
    return (await isolated.relay.call(RELAY_NAMES.findJob, call)) as JobInfo | undefined;
  }

  async cancel(
    connection: string | undefined,
    queue: MessagingTarget,
    id: string,
  ): Promise<boolean> {
    const call: RelayedJobId = { connection, queue, id };
    // The main thread answers whether `cancel` removed the job.
    return (await isolated.relay.call(RELAY_NAMES.cancel, call)) as boolean;
  }

  serve(find: (name: string | undefined) => QueueBase): () => void {
    this._find = find;
    const removes = [
      isolated.relay.register(RELAY_NAME, this._handle),
      isolated.relay.register(RELAY_NAMES.listFailed, this._handleListFailed),
      isolated.relay.register(RELAY_NAMES.retryFailed, this._handleRetryFailed),
      isolated.relay.register(RELAY_NAMES.removeFailed, this._handleRemoveFailed),
      isolated.relay.register(RELAY_NAMES.findJob, this._handleFindJob),
      isolated.relay.register(RELAY_NAMES.cancel, this._handleCancel),
    ];
    return () => {
      removes.forEach((remove) => {
        remove();
      });
    };
  }

  /** The main thread's side: one function, so a second host registers the same handler. */
  private readonly _handle = (payload: unknown): Promise<unknown> => {
    // The payload is the worker's own `RelayedAdd`.
    const call = payload as RelayedAdd;
    const queue = (this._find as (name: string | undefined) => QueueBase)(call.connection);
    return call.op === 'add' ? queue.addMany(call.queue, call.inputs) : queue.addFlow(call.jobs);
  };

  // The main thread's side of the other calls: one function each, so a second host registers the
  // same handler. Each payload is the worker's own call of that relay.

  private readonly _handleListFailed = (payload: unknown): Promise<unknown> => {
    const call = payload as RelayedListFailed;
    return this._connectionOf(call).listFailed(call.queue, call.query);
  };

  private readonly _handleRetryFailed = (payload: unknown): Promise<unknown> => {
    const call = payload as RelayedFailedIds;
    return this._connectionOf(call).retryFailed(call.queue, call.ids);
  };

  private readonly _handleRemoveFailed = (payload: unknown): Promise<unknown> => {
    const call = payload as RelayedFailedIds;
    return this._connectionOf(call).removeFailed(call.queue, call.ids);
  };

  private readonly _handleFindJob = (payload: unknown): Promise<unknown> => {
    const call = payload as RelayedJobId;
    return this._connectionOf(call).findJob(call.queue, call.id);
  };

  private readonly _handleCancel = (payload: unknown): Promise<unknown> => {
    const call = payload as RelayedJobId;
    return this._connectionOf(call).cancel(call.queue, call.id);
  };

  /** The main thread's connection of a relayed call (`main` without a name). */
  private _connectionOf(call: RelayedJobCall): QueueBase {
    return (this._find as (name: string | undefined) => QueueBase)(call.connection);
  }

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
