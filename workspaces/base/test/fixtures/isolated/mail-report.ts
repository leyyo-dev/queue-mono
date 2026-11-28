import { asl, Fqn, Isolated } from '@leyyo/core';
import { Dispatcher, Enqueue, enqueued, type DispatchOptions } from '@leyyo/queue';

/** A dispatcher the isolated class adds jobs with. */
@Dispatcher()
@Fqn('queue-test.ReceiptDispatcher')
export class ReceiptDispatcher {
  @Enqueue('emails.send-receipt')
  send(data: { orderId: string }, options?: DispatchOptions): Promise<string> {
    return enqueued(data, options);
  }
}

/** A class the tests run in an isolated worker: it adds a job, and the main thread adds it. */
@Isolated()
@Fqn('queue-test.MailReport')
export class MailReport {
  /** Adds one job; answers its id and the correlation id of the worker's call. */
  async add(orderId: string): Promise<{ id: string; correlationId: string }> {
    const id = await new ReceiptDispatcher().send({ orderId });
    return { id, correlationId: asl.correlationId ?? '' };
  }

  /** Adds a job with a header only the connection writes; the main thread refuses it. */
  async addReserved(): Promise<string> {
    return new ReceiptDispatcher().send({ orderId: 'o-0' }, { headers: { 'data-version': '9' } });
  }
}
