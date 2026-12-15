import { AsyncLocalStorage } from 'node:async_hooks';
import type { CallTracer, HeaderBag } from '@leyyo/core';

/** A span of the fake tracer. */
export interface FakeSpan {
  readonly name: string;
  readonly traceId: string;
  readonly spanId: string;
}

/**
 * A tracer like `@leyyo/app-otel`'s, for the tests of an isolated worker: the active span is the
 * parent, else the trace read from the headers; `traceparent` written and read as W3C Trace
 * Context. A new trace takes `traceId` when given.
 */
export class FakeTracer implements CallTracer {
  private readonly _active = new AsyncLocalStorage<FakeSpan>();
  private _next = 0;

  constructor(private readonly _traceId?: string) {}

  start(name: string, _kind: string, parent: unknown): ReturnType<CallTracer['start']> {
    const base = this._active.getStore() ?? (parent as FakeSpan | undefined);
    const span: FakeSpan = {
      name,
      traceId: base?.traceId ?? this._traceId ?? this._id(32),
      spanId: this._id(16),
    };
    return { within: (fn) => this._active.run(span, fn), end: () => undefined };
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
      : { name: 'remote', traceId, spanId };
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
