import {
  closing,
  type Connection,
  connections,
  containerOf,
  healthChecks,
  Injectable,
  OnBootstrap,
  OnShutdown,
  tasks,
} from '@leyyo/core';
import type { QueueBase } from './base.ts';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { dispatchers } from './dispatcher.ts';
import { queues } from './pool.ts';
import { workers } from './worker.ts';

// The pool with the methods the package uses itself.

/**
 * Puts the queue connections into the lifecycle: they open at bootstrap and close at shutdown.
 * Every connection gets a non-critical health check, `queue-<name>`, through `healthChecks` of
 * `@leyyo/core`: the server answers its ping and every worker of the pod is alive (a dead one
 * makes the check `DOWN`, so the service `DEGRADED`), with the workers and the jobs waiting in
 * its details, and `queueMetrics` measures the jobs; both reach the endpoints once the
 * application plugs a health and metrics package into the core. Joins the application when the package is imported; never call it yourself.
 */
@Injectable()
export class QueueHost {
  /**
   * Opens every attached connection, registers their health checks, declares the dispatchers,
   * then starts the workers. A required connection that fails stops the start; an optional one
   * (`.optional()`) is tried again in the background, and its workers start once it is back. In
   * a task of `leyyo run` the workers are not started (`tasks.isTask`): the connections open and
   * the dispatchers are declared, so the task may add jobs, but nothing takes them.
   * @throws {DeveloperError} the checks of `workers.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    queues.$leyyo.verify();
    await Promise.all(
      queues.list().map((q) =>
        connections.open({
          area: 'queue',
          name: q.name,
          open: () => q.connect(),
          probe: () => this._probe(q),
          unavailable: () => new QueueUnavailableError({ queue: q.name, op: 'down' }),
        }),
      ),
    );
    this._registerChecks();
    // The handlers of the application this host runs in, not every class of the process.
    const container = containerOf(this);
    dispatchers.declare(container);
    if (!tasks.isTask) {
      await workers.mount({ container });
    }
  }

  /** Stops the workers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('queue');
    await workers.stop();
    // One failed close never stops the others, and it is logged, never swallowed.
    await Promise.all(
      queues
        .list()
        .map((c) => closing.quietly(() => c.close(), { area: 'queue', connection: c.name })),
    );
  }

  /** A non-critical health check per connection, once per process. */
  private _registerChecks(): void {
    for (const connection of queues.list()) {
      const name = `queue-${connection.name}`;
      if (!healthChecks.has(name)) {
        healthChecks.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: async (signal) => {
            await connection.ping();
            return this._workersOf(connection, signal);
          },
        });
      }
    }
  }

  /**
   * The workers of a connection for its check: `DOWN` when one is down, with every worker in the
   * details; nothing (`UP`) when the pod has none.
   */
  private async _workersOf(
    connection: QueueBase,
    signal: AbortSignal,
  ): Promise<{ status: 'UP' | 'DOWN'; details: { workers: unknown } } | undefined> {
    const found = await connection.workers(signal);
    if (found.length === 0) {
      return undefined;
    }
    return {
      status: found.some((w) => w.status === 'down') ? 'DOWN' : 'UP',
      details: { workers: found },
    };
  }

  /**
   * Tells whether a connection known to be down is back; once it is, the workers that waited for
   * it start (not in a task of `leyyo run`).
   */
  private async _probe(queue: QueueBase): Promise<void> {
    await connections.probe(queue);
    // Up before the workers start, or their calls would fail at once again.
    connections.find('queue', queue.name)?.report();
    if (!tasks.isTask) {
      await workers.mountWaiting(queue.name);
    }
  }

  /** The state of a connection for its health check, once it was opened. */
  private _connectionOf(name: string): { connection?: Connection } {
    const connection = connections.find('queue', name);
    return connection === undefined ? {} : { connection };
  }
}
