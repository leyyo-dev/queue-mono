import { asl, Fqn, Isolated, tracing } from '@leyyo/core';
import { FakeTracer } from '../fake-tracer.ts';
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

  /** Starts `count` adds at once, without awaiting one before the next. */
  async addAtOnce(count: number): Promise<void> {
    const dispatcher = new ReceiptDispatcher();
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        dispatcher.send({ orderId: `o-${String(index)}` }),
      ),
    );
  }

  /** Adds in a span of a trace of its own, as `@leyyo/app-otel` would in the worker. */
  async addTraced(traceId: string): Promise<void> {
    const tracer = new FakeTracer(traceId);
    tracing.use(tracer);
    const span = tracer.start('report', 'internal', undefined);
    await span.within(() => new ReceiptDispatcher().send({ orderId: 'o-t' }));
  }

  /** Adds a job with a header only the connection writes; the main thread refuses it. */
  async addReserved(): Promise<string> {
    return new ReceiptDispatcher().send({ orderId: 'o-0' }, { headers: { 'data-version': '9' } });
  }
}
