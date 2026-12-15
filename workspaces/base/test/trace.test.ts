import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { AsyncLocalStorage } from 'node:async_hooks';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { logger, tracing, type CallTracer, type HeaderBag } from '@leyyo/core';
import { OnJob, queues, Worker, workers } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

/** A span of the fake tracer. */
interface FakeSpan {
  readonly name: string;
  readonly kind: string;
  readonly traceId: string;
  readonly spanId: string;
  readonly parentId: string | undefined;
}

/**
 * A tracer like `@leyyo/app-otel`'s: the active span is the parent, else the trace read from the
 * headers; `traceparent` written and read as W3C Trace Context.
 */
class FakeTracer implements CallTracer {
  readonly spans: FakeSpan[] = [];
  private readonly _active = new AsyncLocalStorage<FakeSpan>();
  private _next = 0;

  start(name: string, kind: string, parent: unknown): ReturnType<CallTracer['start']> {
    const base = this._active.getStore() ?? (parent as FakeSpan | undefined);
    const span: FakeSpan = {
      name,
      kind,
      traceId: base?.traceId ?? this._id(32),
      spanId: this._id(16),
      parentId: base?.spanId,
    };
    this.spans.push(span);
    return {
      within: (fn) => this._active.run(span, fn),
      end: () => undefined,
    };
  }

  inject(headers: Record<string, string>): void {
    const span = this._active.getStore();
    if (span !== undefined) {
      headers['traceparent'] = `00-${span.traceId}-${span.spanId}-01`;
    }
  }

  extract(headers: HeaderBag): unknown {
    const value = headers['traceparent'];
    const [, traceId, spanId] = (typeof value === 'string' ? value : '').split('-');
    return traceId === undefined || spanId === undefined
      ? undefined
      : { name: 'remote', kind: 'remote', traceId, spanId, parentId: undefined };
  }

  activeIds(): { traceId: string; spanId: string } | undefined {
    const span = this._active.getStore();
    return span === undefined ? undefined : { traceId: span.traceId, spanId: span.spanId };
  }

  private _id(length: number): string {
    this._next++;
    return this._next.toString(16).padStart(length, '0');
  }
}

const TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
const PARENT_ID = '00f067aa0ba902b7';

@Worker()
class ReceiptMailWorker {
  @OnJob('emails.send-receipt')
  send(): Promise<void> {
    return Promise.reject(new Error('mail server down'));
  }
}

afterEach(async () => {
  await workers.stop();
  workers.$testReset();
  queues.$testReset();
  logger.$testReset();
  tracing.$testReset();
});

describe('trace of a job', () => {
  test('[queue-t237] the worker continues the trace of the job; the lines after the handler carry it', async () => {
    const tracer = new FakeTracer();
    tracing.use(tracer);
    const printed: string[] = [];
    const spies = (['log', 'warn', 'error'] as const).map((k) =>
      vi.spyOn(console, k).mockImplementation((text: unknown) => {
        printed.push(String(text));
      }),
    );
    onTestFinished(() => {
      for (const spy of spies) {
        spy.mockRestore();
      }
    });
    const queue = QueueMemory.create().configure({ retries: 0 }).attach();
    await queue.connect();
    await workers.mount({ workers: [ReceiptMailWorker] });
    await queue.add('emails.send-receipt', {
      data: {},
      headers: { traceparent: `00-${TRACE_ID}-${PARENT_ID}-01` },
    });
    await testTool.until(() => printed.some((p) => p.includes('handler failed')), {
      timeoutMs: 5_000,
      intervalMs: 10,
    });
    await testTool.flush();
    const job = tracer.spans.find((s) => s.name === 'process emails.send-receipt');
    testMatch.like(job, { kind: 'queue', traceId: TRACE_ID, parentId: PARENT_ID });
    testMatch.like(
      tracer.spans.find((s) => s.name.includes('ReceiptMailWorker')),
      { traceId: TRACE_ID, parentId: job?.spanId },
    );
    // The handler's failure is written after its span ended.
    const line = printed.find((p) => p.includes('handler failed'));
    assert.ok(line !== undefined);
    testMatch.like(JSON.parse(line), { context: { kind: 'queue', traceId: TRACE_ID } });
  });

  test("[queue-t321] the base's line of a failed job carries the trace of the job too", async () => {
    const tracer = new FakeTracer();
    tracing.use(tracer);
    const printed: string[] = [];
    const spies = (['log', 'warn', 'error'] as const).map((k) =>
      vi.spyOn(console, k).mockImplementation((text: unknown) => {
        printed.push(String(text));
      }),
    );
    onTestFinished(() => {
      for (const spy of spies) {
        spy.mockRestore();
      }
    });
    const queue = QueueMemory.create().configure({ retries: 0 }).attach();
    await queue.connect();
    await workers.mount({ workers: [ReceiptMailWorker] });
    await queue.add('emails.send-receipt', {
      data: {},
      headers: { traceparent: `00-${TRACE_ID}-${PARENT_ID}-01` },
    });
    const line = await testTool.until(() =>
      printed.find((p) => p.includes('a job failed and is not tried again')),
    );
    testMatch.like(JSON.parse(line), { context: { kind: 'queue', traceId: TRACE_ID } });
  });
});
