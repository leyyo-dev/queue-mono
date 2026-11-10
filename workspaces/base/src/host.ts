import { Injectable, OnBootstrap, OnShutdown, packageGuard } from '@leyyo/core';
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
   * then starts the workers.
   * @throws {DeveloperError} the checks of `workers.mount`.
   */
  @OnBootstrap()
  async connect(): Promise<void> {
    queuePool.verify();
    await Promise.all(queuePool.list().map((c) => c.connect()));
    await this._attachInfra();
    dispatchers.declare();
    await workers.mount();
  }

  /** Stops the workers, then closes every connection; one that fails to close keeps no other open. */
  @OnShutdown()
  async close(): Promise<void> {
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
        infra.health.register({ name, critical: false, check: () => connection.ping() });
        checked.add(name);
      }
    }
  }
}
