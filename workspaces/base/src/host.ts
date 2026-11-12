import {
  connections,
  Injectable,
  type Connection,
  OnBootstrap,
  OnShutdown,
  packageGuard,
  tasks,
} from '@leyyo/core';
import type { QueueBase } from './base.ts';
import { QueueUnavailableError } from './errors/queue-unavailable.error.ts';
import { dispatchers } from './dispatcher.ts';
import { queueMetrics } from './metrics.ts';
import { queues, type QueuePoolImpl } from './pool.ts';
import { workers } from './worker.ts';

// The pool with the methods the package uses itself.
const queuePool = queues as QueuePoolImpl;

// Names of the health checks registered so far; a check is registered once per process.
const checked = new Set<string>();

/**
 * Puts the queue connections into the lifecycle: they open at bootstrap and close at shutdown.
 * When the application has imported `@leyyo/app-infra`, every connection gets a non-critical
 * health check, `queue-<name>`, and `queueMetrics` measures the jobs. Joins the application when the package is imported; never call it yourself.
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
    queuePool.verify();
    await Promise.all(
      queuePool.list().map((q) =>
        connections.open({
          area: 'queue',
          name: q.name,
          open: () => q.connect(),
          probe: () => this._probe(q),
          unavailable: () => new QueueUnavailableError({ queue: q.name, op: 'down' }),
        }),
      ),
    );
    await this._attachInfra();
    dispatchers.declare();
    if (!tasks.isTask) {
      await workers.mount();
    }
  }

  /** Stops the workers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
    connections.stop('queue');
    await workers.stop();
    await Promise.allSettled(queuePool.list().map((c) => c.close()));
  }

  /**
   * A check per connection and the metrics of `queueMetrics`, when the application has imported
   * `@leyyo/app-infra`; it is never loaded from here, so an application without it gets no infra
   * endpoints.
   */
  private async _attachInfra(): Promise<void> {
    if (!packageGuard.has('@leyyo/app-infra')) {
      return;
    }
    const infra = await import('@leyyo/app-infra');
    queueMetrics.attach(infra.metrics);
    for (const connection of queuePool.list()) {
      const name = `queue-${connection.name}`;
      if (!checked.has(name)) {
        infra.health.register({
          name,
          critical: false,
          ...this._connectionOf(connection.name),
          check: () => connection.ping(),
        });
        checked.add(name);
      }
    }
  }

  /**
   * Tells whether a connection known to be down is back; once it is, the workers that waited for
   * it start (not in a task of `leyyo run`).
   */
  private async _probe(queue: QueueBase): Promise<void> {
    await (queue.isConnected ? queue.ping() : queue.connect());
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
