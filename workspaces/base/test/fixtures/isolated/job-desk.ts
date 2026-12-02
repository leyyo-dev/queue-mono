import { asl, Fqn, Isolated } from '@leyyo/core';
import {
  queues,
  type FailedJobPage,
  type FailedJobQuery,
  type JobInfo,
  type QueueBase,
} from '@leyyo/queue';

/** What the worker saw of its pool and of the stub `queues.get` answered. */
export interface StubView {
  /** The connections attached in the worker. */
  readonly attached: number;
  readonly tech: string;
  readonly isConnected: boolean;
  /** The key of the error `native` threw. */
  readonly nativeError: string;
  /** Whether a second `get` answers the same stub. */
  readonly isSameStub: boolean;
}

/** The key of a developer error, or the thrown value's text. */
const keyOf = (e: unknown): string =>
  typeof e === 'object' && e !== null && 'code' in e ? String(e.code) : String(e);

/** A class the tests run in an isolated worker: it calls its queues by hand, through `queues.get`. */
@Isolated()
@Fqn('queue-test.JobDesk')
export class JobDesk {
  /** A page of failed jobs, with the correlation id of the worker's call. */
  async listFailed(
    connection: string | undefined,
    queue: string,
    query: FailedJobQuery,
  ): Promise<{ page: FailedJobPage; correlationId: string }> {
    const page = await queues.get(connection).listFailed(queue, query);
    return { page, correlationId: asl.correlationId ?? '' };
  }

  /** Tries failed jobs again; answers the correlation id of the worker's call. */
  async retryFailed(connection: string | undefined, queue: string, ids: string[]): Promise<string> {
    await queues.get(connection).retryFailed(queue, ids);
    return asl.correlationId ?? '';
  }

  /** What the queue knows of a job. */
  findJob(connection: string | undefined, queue: string, id: string): Promise<JobInfo | undefined> {
    return queues.get(connection).findJob(queue, id);
  }

  /** Adds a job on a connection taken by hand, then cancels it; answers the id and the cancel. */
  async addAndCancel(
    connection: string,
    queue: string,
    orderId: string,
  ): Promise<{ id: string; isCancelled: boolean }> {
    const jobs: QueueBase = queues.get(connection);
    const id = await jobs.add(queue, { data: { orderId }, delayMs: 60_000 });
    return { id, isCancelled: await jobs.cancel(queue, id) };
  }

  /** Adds a job on a connection taken by hand and leaves it. */
  add(connection: string, queue: string, orderId: string): Promise<string> {
    return queues.get(connection).add(queue, { data: { orderId } });
  }

  /** What the worker sees of a connection it did not attach. */
  view(connection: string): StubView {
    const stub = queues.get(connection);
    let nativeError: string;
    try {
      const native: unknown = stub.native;
      nativeError = `no error: ${typeof native}`;
    } catch (e) {
      nativeError = keyOf(e);
    }
    return {
      attached: queues.list().length,
      tech: stub.tech,
      isConnected: stub.isConnected,
      nativeError,
      isSameStub: queues.get(connection) === stub,
    };
  }
}
