import {
  closing,
  type Connection,
  connections,
  type ConnectionSpec,
  containerOf,
  healthChecks,
  type HookCall,
  Injectable,
  logger,
  OnBootstrap,
  OnReady,
  OnServe,
  OnShutdown,
  OnVerify,
  tasks,
  timeLimits,
} from '@leyyo/core';
import { queueAttachWatch } from './attach-watch.ts';
import type { QueueBase } from './base.ts';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { dispatchers } from './dispatcher.ts';
import { queues } from './pool.ts';
import { workers } from './worker.ts';
import { queueRelay } from './relay.ts';

const log = logger.named('leyyo.queue.QueueHost');
const DEFAULT_SHUTDOWN_MS = 10_000;

/**
 * Puts the queue connections into the lifecycle: a connection with a worker (or an eager one) opens
 * at bootstrap, any other on its first add; all close at shutdown.
 * Every connection gets a non-critical health check, `queue-<name>`, through `healthChecks` of
 * `@leyyo/core`: the server answers its ping and every worker of the pod is alive (a dead one
 * makes the check `DOWN`, so the service `DEGRADED`), with the workers and the jobs waiting in
 * its details, and `queueMetrics` measures the jobs; both reach the endpoints once the
 * application plugs a health and metrics package into the core.
 * A connection attached after `connect` ran (inside a bootstrap hook that runs after it, or while
 * the application runs) joins the same way as it is attached, with the workers and dispatchers
 * that name it.
 * Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class QueueHost {
  /** Removes the main thread's side of the relay of isolated workers. */
  private _unserve: (() => void) | undefined;
  /** The starts of the connections attached after `connect`, not waited for yet. */
  private _late: Promise<unknown>[] = [];
  /** Whether the start still waits for the late ones (`connectLate` at `verify` has not run). */
  private _isStarting = true;

  /**
   * Reads the config of every attached connection (a wrong config stops the start, opened or not),
   * prepares the workers, opens the connections a worker uses and the eager ones
   * (`.configure({ eager: true })`, `QUEUE_<DRIVER>_EAGER`, `QUEUE_EAGER`), registers their health
   * checks and declares the dispatchers; the workers start in `serve`. Any other connection opens on its
   * first add (its driver loads its library then), and its health check is `UP` until then. A
   * required connection that fails stops the start; an optional one (`.optional()`) is tried again
   * in the background, and its workers start once it is back (the restore of its connection, run
   * again with backoff while one of them fails; a developer error drops it; its check is `DOWN`
   * meanwhile). In a task of `leyyo run` the workers are not started (`tasks.isTask`): the
   * dispatchers are declared and the task may add jobs, but nothing takes them. It also registers
   * the main thread's side of the relay that adds for isolated workers (`isolated.relay` of
   * `@leyyo/core`); in an isolated worker it does nothing: the worker opens no connection, starts
   * no worker, and its adds go to the main thread.
   * A worker or a dispatcher of a connection that is not attached yet waits for it until
   * `connectLate` at `verify`, which refuses the ones still left (`leyyo.queue.not-found`).
   * @throws {DeveloperError} `leyyo.queue.eager-request` for `QUEUE_EAGER=true` on a connection of
   * the request scope, and the checks of `workers.prepare` (`leyyo.queue.request-inbound`).
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    if (queueRelay.isActive) {
      // An isolated worker opens no connection and starts no worker: its adds go to the main
      // thread's connections (common-1463).
      return;
    }
    this._unserve?.();
    this._unserve = queueRelay.serve((name) => queues.get(name));
    queues.$leyyo.verify();
    const list = queues.list();
    // From here on a connection joins as it is attached (record-39).
    this._late = [];
    this._isStarting = true;
    queueAttachWatch.watch((q) => {
      this._startLate(q);
    });
    // Read and checked at start, also for a connection that opens later.
    list.forEach((q) => q.$leyyo.options());
    const specs = list.map((q) => this._specOf(q));
    specs.forEach((s) => connections.register(s));
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    // The workers first: they decide which connections open at start.
    if (!tasks.isTask) {
      workers.prepare({ container });
    }
    await connections.startAll(specs);
    this._registerChecks();
    // Connection by connection: the dispatchers of one not attached yet are declared as it is
    // attached.
    list.forEach((q) => {
      dispatchers.declare(container, q.name);
    });
  }

  /**
   * Waits for the connections attached after `connect` (inside a bootstrap or a ready hook): the
   * config of each was read as it was attached, its workers prepared and its dispatchers declared,
   * and it opened then when it has a pulling worker or is eager. A wrong config, a required
   * connection that cannot open or a declaration that is refused stops the start here, as in
   * `connect`. Runs at `ready` and again at `verify`, after every ready hook; at `verify` a worker
   * or a dispatcher whose connection is still not attached stops the start, as it did at
   * bootstrap. A connection attached later still joins (its failure logged as an error). A caller
   * outside a lifecycle runs it between `connect` and `serve`.
   * @throws {ConfigLoadError}, the errors of a connection's open, the checks of `workers.prepare`
   * and `dispatchers.declare`, and {DeveloperError} `leyyo.queue.not-found`.
   */
  @OnReady()
  @OnVerify()
  async connectLate(call?: HookCall): Promise<void> {
    if (queueRelay.isActive) {
      return;
    }
    try {
      while (this._late.length > 0) {
        const batch = this._late;
        this._late = [];
        const failed = (await Promise.allSettled(batch)).find((r) => r.status === 'rejected');
        if (failed !== undefined) {
          throw failed.reason;
        }
      }
      if (call?.stage !== 'ready') {
        this._assertAttached();
      }
    } finally {
      if (call?.stage !== 'ready') {
        this._isStarting = false;
      }
    }
  }

  /**
   * Brings a connection attached after `connect` into the lifecycle: known to `connections` at
   * once, so its first add opens it; the rest (`_joinLate`) in the background, waited for by
   * `connectLate` during the start and logged as an error after it.
   */
  private _startLate(queue: QueueBase): void {
    const spec = this._specOf(queue, false);
    connections.register(spec);
    this._registerChecks([queue]);
    // After the code that attached it, as the rest of a setup written right after `.attach()`.
    const starting = Promise.resolve().then(() => this._joinLate(queue));
    if (this._isStarting) {
      // `connectLate` reads the error; this copy keeps one nobody waits for from being unhandled.
      starting.catch(() => undefined);
      this._late.push(starting);
      return;
    }
    starting.catch((e: unknown) => {
      log.error('A queue connection attached after the start failed', e, {
        connection: queue.name,
        driver: queue.tech,
      });
    });
  }

  /**
   * What `connect` does for a connection attached in time, for one attached late, in its order:
   * the config read, its workers prepared (they decide whether it opens), the connection started
   * and its dispatchers declared. The serve hook starts its workers with the others; one attached
   * after the start has none (`connectLate` refused the workers and dispatchers of a connection
   * still missing at `verify`).
   */
  private async _joinLate(queue: QueueBase): Promise<void> {
    queue.$leyyo.options();
    if (!tasks.isTask) {
      workers.prepareLate(queue.name);
    }
    await connections.start(this._specOf(queue));
    dispatchers.declare(containerOf(this), queue.name);
  }

  /**
   * Refuses a worker or a dispatcher whose connection was not attached by the end of the start.
   * @throws {DeveloperError} `leyyo.queue.not-found`.
   */
  private _assertAttached(): void {
    const named = [
      ...(tasks.isTask ? [] : workers.unattached()),
      ...dispatchers.connections(containerOf(this)),
    ];
    for (const name of named) {
      queues.get(name);
    }
  }

  /**
   * Starts the workers once every check of the start passed (common-1774), so a start that fails
   * never takes a job. A worker that cannot start still fails the start.
   * @throws {DeveloperError} the checks of `workers.mount`.
   */
  @OnServe()
  async serve(): Promise<void> {
    if (!queueRelay.isActive && !tasks.isTask) {
      await workers.mount({ container: containerOf(this) });
    }
  }

  /** Stops the workers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(call?: HookCall): Promise<void> {
    this._unserve?.();
    this._unserve = undefined;
    queueAttachWatch.unwatch();
    this._late = [];
    connections.stop('queue');
    // Reserve time for connection cleanup even when a worker is stuck.
    const phaseMs = Math.max(1, Math.floor((call?.timeoutMs ?? DEFAULT_SHUTDOWN_MS) / 3));
    const stopping = closing.quietly(() => workers.stop(), { area: 'queue', phase: 'workers' });
    if (await timeLimits.outlasts(stopping, phaseMs)) {
      log.warn('queue workers did not stop in time', { timeoutMs: phaseMs });
    }
    await Promise.all(
      // A close builds nothing: a setup left without .attach() was never started.
      queues.$leyyo.attached().map(async (connection) => {
        const fields = { area: 'queue', connection: connection.name };
        const disconnecting = closing.quietly(() => connection.close(phaseMs), fields);
        if (await timeLimits.outlasts(disconnecting, phaseMs)) {
          log.warn('a queue connection did not close in time', { ...fields, timeoutMs: phaseMs });
        }
      }),
    );
  }

  /** How `connections` opens a queue connection, and when (its direction, whether it is eager). */
  private _specOf(queue: QueueBase, isEager = queue.$leyyo.isEager()): ConnectionSpec {
    return {
      area: 'queue',
      name: queue.name,
      open: () => queue.connect(),
      probe: () => connections.probe(queue),
      restore: () => this._restore(queue.name),
      unavailable: () =>
        new QueueUnavailableError({ connection: queue.name, driver: queue.tech, op: 'down' }),
      direction: queue.direction,
      isEager,
    };
  }

  /** A non-critical health check per connection, once per process. */
  private _registerChecks(list: readonly QueueBase[] = queues.list()): void {
    for (const connection of list) {
      const name = `queue-${connection.name}`;
      if (!healthChecks.has(name)) {
        healthChecks.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          // A connection left for its first add is UP, with the workers held back on it.
          idleDetails: () => this._heldOf(connection.name),
          check: async (signal) => {
            await connection.ping();
            return this._workersOf(connection, signal);
          },
        });
      }
    }
  }

  /**
   * The workers of a connection for its check: `DOWN` when one is down or a worker still waits
   * for the connection (`waiting`), with every worker, the workers held back (waiting for
   * `workers.start`, never down) and the waiting ones in the details; nothing (`UP`) when the pod
   * has none of them.
   */
  private async _workersOf(
    connection: QueueBase,
    signal: AbortSignal,
  ): Promise<{ status: 'UP' | 'DOWN'; details: Record<string, unknown> } | undefined> {
    const found = await connection.workers(signal);
    const held = this._heldOf(connection.name);
    const waiting = workers.waiting(connection.name);
    if (found.length === 0 && held === undefined && waiting.length === 0) {
      return undefined;
    }
    return {
      // A worker still waiting while the connection answers runs nothing: the check is DOWN.
      status: found.some((w) => w.status === 'down') || waiting.length > 0 ? 'DOWN' : 'UP',
      details: {
        ...(found.length === 0 ? {} : { workers: found }),
        ...held,
        ...(waiting.length === 0 ? {} : { waiting }),
      },
    };
  }

  /** The workers held back on a connection, for its check; `undefined` without any. */
  private _heldOf(connection: string): { held: readonly string[] } | undefined {
    const held = workers.held(connection);
    return held.length === 0 ? undefined : { held };
  }

  /**
   * Starts the workers that waited for a connection that was down (not in a task of `leyyo run`):
   * the restore of its connection, run by the core each time it is back and again with backoff
   * while one of them fails.
   */
  private async _restore(queue: string): Promise<void> {
    if (!tasks.isTask) {
      await workers.mountWaiting(queue);
    }
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('queue', name);
    return connection === undefined ? {} : { connection };
  }
}
