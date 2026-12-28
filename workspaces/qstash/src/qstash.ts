import { BaseError, DeveloperError, Fqn, logger, provider, transportPolicy } from '@leyyo/core';
import { HttpClient, HttpClientTimeoutError } from '@leyyo/http';
import {
  QueueAuthenticationError,
  QueueBase,
  QueueQuotaError,
  QueueSetup,
  QueueTimeoutError,
  QueueUnavailableError,
  type JobInfo,
  type JobOutcome,
  type QueueErrorClass,
  type QueueSettings,
  type WireJob,
  type WireProcessor,
  type WireProcessOptions,
} from '@leyyo/queue';
import { HttpServerProvider, httpServer, type HttpReply, type HttpRequest } from '@leyyo/server';
import { webhookSchemes } from '@leyyo/webhook-signature';
import {
  QUEUE_QSTASH_BASE_URL,
  QueueQstashConfig,
  type QueueQstashOptions,
} from './config/qstash.config.ts';
import { FQN } from './leyyo/namespace.ts';

/** The setup of `QueueQstash`: `.configure(...)`, `.attach()`. */
export class QueueQstashSetup extends QueueSetup<QueueQstash, QueueQstashOptions> {}

/** The path of the route that takes the jobs, below the context path. */
const ROUTE = '/leyyo/queue/qstash';
/** The prefix of the job's headers among the headers of a delivery (`Upstash-Forward-` strips its own). */
const HEADER = 'leyyo-h-';
/** The header of a delivery with the job's own wait between tries, for an answer without a worker. */
const WAIT_HEADER = 'leyyo-retry-delay';
/** The least wait asked for a delivery that finds no worker, in seconds: each one costs a try. */
const NO_WORKER_WAIT_SECONDS = 60;
/** The longest wait QStash takes from an answer, in seconds. */
const MAX_WAIT_SECONDS = 86_400;
/** The answer that tells QStash not to try a job again. */
const NON_RETRYABLE = 489;

const log = logger.named('leyyo.queue.QueueQstash');

/** The answer of `POST /v2/publish/...`. */
interface PublishAnswer {
  readonly messageId?: unknown;
}

/** A worker of a queue of this process, and the jobs it runs now. */
interface QueueWorker {
  readonly options: WireProcessOptions;
  readonly running: Set<Promise<unknown>>;
  isStopped: boolean;
}

/** The workers of one queue in this process, and the deliveries waiting for a free slot. */
interface QueueRoute {
  readonly workers: QueueWorker[];
  readonly waiting: (() => void)[];
}

/** The owner of the route: a path under `/leyyo/` is Leyyo's. */
@Fqn(FQN)
class QueueQstashRoute {}

/**
 * A job queue on Upstash QStash, over its HTTP API (no SDK):
 * `QueueQstash.create().configure(QUEUE_QSTASH_CONFIG).attach()` reads `QUEUE_QSTASH_*`. QStash
 * delivers jobs to the service instead of being polled: a job is published to
 * `{deliveryUrl}/leyyo/queue/qstash/{queue}`, a route the connection adds to the HTTP server of
 * `@leyyo/server` with its first worker. The route checks the signature of every delivery
 * (`Upstash-Signature`, a JWT under the signing keys, `qstash` of `@leyyo/webhook-signature`),
 * runs the job in the worker of its queue, and answers QStash: 200 when it succeeded, 500 to try it
 * again, 489 with `Upstash-NonRetryable-Error` when it failed for good, 503 when no worker of the
 * queue runs here, with a `Retry-After` of at least a minute: QStash counts that delivery as a try. QStash keeps the retries, their waits and the delays; the worker's
 * `concurrency` is kept in the process, a delivery past it waiting for a slot. QStash has no
 * priorities, no progress, no unique keys of this meaning and no way to read a job.
 */
export class QueueQstash extends QueueBase<HttpClient, QueueQstashOptions> {
  private _connected: { client: HttpClient; abort: AbortController } | undefined;
  /** The workers of this connection by queue. */
  private readonly _routes = new Map<string, QueueRoute>();
  private _isRouted = false;

  /** The setup of a QStash queue connection; `main` without a name. */
  static create(name?: string): QueueQstashSetup {
    return new QueueQstashSetup(
      name,
      (settings, n) => new QueueQstash(n, settings),
      QueueQstashConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueueQstashOptions, QueueQstashOptions>,
  ) {
    super('qstash', name, settings);
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: QueueQstashOptions): QueueQstashOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * Reports the deliveries to the transport policy of `@leyyo/core` (common-1660): QStash sends
   * every job (its data and headers) to `deliveryUrl`, so off loopback it is `https://` unless the
   * connection has an exception (`insecure`). The signature of a delivery proves where it comes
   * from but hides nothing, and no credential of the service travels with it. An empty address is
   * left to the check of `open` (`leyyo.queue.qstash.missing-options`).
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: QueueQstashOptions): void {
    if (options.deliveryUrl.trim() === '') {
      return;
    }
    transportPolicy.check({
      kind: 'qstash-delivery',
      name: this.name,
      address: options.deliveryUrl,
      tls: /^https:\/\//i.test(options.deliveryUrl.trim()) ? 'verified' : 'none',
      hasCredentials: false,
      insecure: options.insecure,
      setting: 'QUEUE_QSTASH_DELIVERY_URL (https://), or QUEUE_QSTASH_INSECURE_REASON',
    });
  }

  /** QStash keeps no progress. */
  override readonly hasProgress: boolean = false;
  /** QStash takes messages in no order of priority. */
  override readonly hasPriority: boolean = false;
  /** A delivered message cannot be read back. */
  override readonly hasJobState: boolean = false;
  /** Its deduplication holds for 10 minutes only, not while a job is unfinished. */
  override readonly hasUniqueKey: boolean = false;

  /**
   * The HTTP client of QStash's API.
   * @throws {DeveloperError} `leyyo.queue.not-open` before `connect`.
   */
  get native(): HttpClient {
    return this.assertOpen(this._connected, 'QStash').client;
  }

  /** Whether the client is made and answered. */
  get isConnected(): boolean {
    return this._connected !== undefined;
  }

  /**
   * Makes the client and asks QStash for an answer, so a wrong token fails at start.
   * @throws {DeveloperError} `leyyo.queue.qstash.missing-options` without a token, a signing key or
   * the delivery address.
   */
  protected async open(signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this._connected !== undefined) {
      return;
    }
    const { token, currentSigningKey, deliveryUrl, baseUrl, callTimeoutMs } = this.resolved();
    if (token === '' || currentSigningKey === '' || deliveryUrl === '') {
      throw new DeveloperError(
        'leyyo.queue.qstash.missing-options',
        'A QStash connection needs its token, its current signing key and the delivery address',
        {
          connection: this.name,
          driver: this.tech,
          hint: 'The token adds jobs, the signing key checks their deliveries, and the delivery address is where QStash sends them.',
          fix: 'Set QUEUE_QSTASH_TOKEN, QUEUE_QSTASH_CURRENT_SIGNING_KEY and QUEUE_QSTASH_DELIVERY_URL.',
        },
      );
    }
    const client = new HttpClient({
      name: `qstash-${this.name}`,
      baseUrl: baseUrl ?? QUEUE_QSTASH_BASE_URL,
      // A third party: no correlation id, no baggage; only its own token.
      shouldSendCorrelationId: false,
      shouldPropagate: false,
      // QStash's own scheme: its token as a bearer.
      signer: () => ({ Authorization: `Bearer ${token}` }),
      ...(callTimeoutMs === undefined || callTimeoutMs === 0 ? {} : { timeoutMs: callTimeoutMs }),
    });
    try {
      await client.get('/v2/queues', signal === undefined ? undefined : { signal });
      signal?.throwIfAborted();
    } catch (e) {
      if (signal?.aborted) {
        throw new QueueUnavailableError({
          connection: this.name,
          driver: this.tech,
          op: 'connect',
        });
      }
      throw e;
    }
    this._connected = { client, abort: new AbortController() };
  }

  protected async sendPing(): Promise<void> {
    const { client, abort } = this.assertOpen(this._connected, 'QStash');
    await client.get('/v2/queues', { signal: abort.signal });
  }

  protected async enqueue(queue: string, jobs: readonly WireJob[]): Promise<string[]> {
    const { client, abort } = this.assertOpen(this._connected, 'QStash');
    const signal = abort.signal;
    const destination = this._destinationOf(queue);
    const ids: string[] = [];
    for (const job of jobs) {
      try {
        signal.throwIfAborted();
        const { body } = await client.post<PublishAnswer>(`/v2/publish/${destination}`, job.value, {
          headers: this._headersOf(job),
          signal,
        });
        ids.push(typeof body.messageId === 'string' ? body.messageId : '');
      } catch (e) {
        if (signal.aborted) {
          throw new QueueUnavailableError({
            connection: this.name,
            driver: this.tech,
            op: 'add',
            name: queue,
            ids,
          });
        }
        throw this.mapError(e, 'add', { name: queue, ids });
      }
    }
    return ids;
  }

  /** QStash keeps no job a worker could read back (`hasJobState` is false). */
  protected readJob(): Promise<JobInfo | undefined> {
    return Promise.resolve(undefined);
  }

  protected work(options: WireProcessOptions): Promise<WireProcessor> {
    this._route();
    let route = this._routes.get(options.queue);
    if (route === undefined) {
      route = { workers: [], waiting: [] };
      this._routes.set(options.queue, route);
    }
    const worker: QueueWorker = { options, running: new Set(), isStopped: false };
    route.workers.push(worker);
    const owner = route;
    return Promise.resolve({
      stop: async () => {
        worker.isStopped = true;
        owner.workers.splice(owner.workers.indexOf(worker), 1);
        // Waiting deliveries look again: another worker, or none (503).
        for (const resume of owner.waiting.splice(0)) {
          resume();
        }
        await Promise.allSettled([...worker.running]);
      },
    });
  }

  protected disconnect(): Promise<void> {
    this._connected?.abort.abort();
    this._connected = undefined;
    this._routes.clear();
    return Promise.resolve();
  }

  protected override errorClassOf(e: unknown): QueueErrorClass | undefined {
    if (e instanceof HttpClientTimeoutError) {
      return QueueTimeoutError;
    }
    const status = e instanceof BaseError ? e.params['status'] : undefined;
    if (status === 401 || status === 403) {
      return QueueAuthenticationError;
    }
    return status === 429 ? QueueQuotaError : undefined;
  }

  /** Where QStash delivers the jobs of a queue. */
  private _destinationOf(queue: string): string {
    return `${this.resolved().deliveryUrl.replace(/\/+$/, '')}${ROUTE}/${encodeURIComponent(queue)}`;
  }

  /** The headers of a publish: the tries, their waits, the delay, the job's own headers. */
  private _headersOf(job: WireJob): Record<string, string> {
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      'Upstash-Retries': String(job.retries),
      'Upstash-Retry-Delay': job.isBackoff
        ? `${String(job.retryDelayMs)} * pow(2, retried)`
        : String(job.retryDelayMs),
      [`Upstash-Forward-${WAIT_HEADER}`]: `${String(job.retryDelayMs)}${job.isBackoff ? ';backoff' : ''}`,
    };
    if (job.delayMs > 0) {
      headers['Upstash-Delay'] = `${String(Math.ceil(job.delayMs / 1000))}s`;
    }
    for (const [name, value] of Object.entries(job.headers)) {
      headers[`Upstash-Forward-${HEADER}${name}`] = value;
    }
    return headers;
  }

  /** Adds the route that takes the jobs, once, under the server's context path. */
  private _route(): void {
    if (this._isRouted) {
      return;
    }
    const server = provider.find(HttpServerProvider);
    const contextPath = server?.contextPath ?? '';
    httpServer.addRoute({
      method: 'POST',
      path: `${contextPath === '' || contextPath === '/' ? '' : `/${contextPath.replace(/^\/+|\/+$/g, '')}`}${ROUTE}/:queue`,
      owner: QueueQstashRoute,
      acceptsUploads: false,
      handle: (request) => this._deliver(request),
    });
    this._isRouted = true;
  }

  /** Takes one delivery: checks it, runs it in the worker of its queue, answers QStash. */
  private async _deliver(request: HttpRequest): Promise<HttpReply> {
    const queue = request.params['queue'] ?? '';
    const { currentSigningKey, nextSigningKey } = this.resolved();
    try {
      webhookSchemes.verify({
        scheme: 'qstash',
        body: request.rawBody ?? '',
        headers: request.headers,
        secrets:
          nextSigningKey === undefined ? [currentSigningKey] : [currentSigningKey, nextSigningKey],
        url: this._destinationOf(queue),
      });
    } catch (e) {
      log.warn('a qstash delivery with a wrong signature was refused', BaseError.cast(e), {
        queue: this.name,
        name: queue,
      });
      return this._reply(401);
    }
    const route = this._routes.get(queue);
    const worker = route === undefined ? undefined : await this._slot(route);
    if (route === undefined || worker === undefined) {
      // No worker here (paused, stopping, held back): QStash tries again later, when one may run. It
      // counts this try, so the wait is long enough for a resume, never shorter than the job's own.
      log.warn('a qstash delivery found no worker; it costs the job a try', {
        queue: this.name,
        name: queue,
        jobId: request.headers['upstash-message-id'],
      });
      return this._reply(503, { 'Retry-After': String(this._noWorkerWait(request)) });
    }
    const run = this._run(worker, request);
    worker.running.add(run);
    try {
      const outcome = await run;
      if (outcome.isOk) {
        return this._reply(200);
      }
      return outcome.isFinal
        ? this._reply(NON_RETRYABLE, { 'Upstash-NonRetryable-Error': 'true' })
        : this._reply(500);
    } finally {
      worker.running.delete(run);
      route.waiting.shift()?.();
    }
  }

  /** The wait asked for a delivery without a worker, in seconds. */
  private _noWorkerWait(request: HttpRequest): number {
    const [delay = '', isBackoff] = (request.headers[WAIT_HEADER] ?? '').split(';');
    const delayMs = this._countOf(delay);
    const retried = this._countOf(request.headers['upstash-retried']);
    const ownMs = isBackoff === undefined ? delayMs : delayMs * 2 ** retried;
    return Math.min(MAX_WAIT_SECONDS, Math.max(NO_WORKER_WAIT_SECONDS, Math.ceil(ownMs / 1000)));
  }

  /** A count of a header; 0 without one or for anything else. */
  private _countOf(value: string | undefined): number {
    const count = Number(value ?? '0');
    return Number.isSafeInteger(count) && count > 0 ? count : 0;
  }

  /** Runs the job of a delivery; a timed-out handler keeps its slot until it ends. */
  private async _run(worker: QueueWorker, request: HttpRequest): Promise<JobOutcome> {
    const headers: Record<string, string> = {};
    for (const [name, value] of Object.entries(request.headers)) {
      if (name.startsWith(HEADER)) {
        headers[name.slice(HEADER.length)] = value;
      }
    }
    const outcome = await worker.options.onJob({
      id: request.headers['upstash-message-id'] ?? '',
      value: new TextDecoder().decode(request.rawBody ?? new Uint8Array()),
      headers,
      attempt: this._countOf(request.headers['upstash-retried']) + 1,
      retries: this._countOf(request.headers['upstash-retries']),
    });
    if (!outcome.isOk && outcome.overrun !== undefined) {
      await outcome.overrun;
    }
    return outcome;
  }

  /**
   * A worker of the queue with a free slot of its `concurrency`, waiting for one when all are
   * busy; `undefined` when no worker runs.
   */
  private async _slot(route: QueueRoute): Promise<QueueWorker | undefined> {
    for (;;) {
      const live = route.workers.filter((w) => !w.isStopped);
      if (live.length === 0) {
        return undefined;
      }
      const free = live.find((w) => w.running.size < w.options.concurrency);
      if (free !== undefined) {
        return free;
      }
      await new Promise<void>((resolve) => {
        route.waiting.push(resolve);
      });
    }
  }

  /** An answer to QStash without a body. */
  private _reply(status: number, headers: Record<string, string> = {}): HttpReply {
    return { status, headers, body: undefined };
  }
}
