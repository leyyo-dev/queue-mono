import { Fqn, Isolated } from '@leyyo/core';
import { queues } from '@leyyo/queue';

/** A class the bench runs in an isolated worker: its adds go to the main thread's connection. */
@Isolated()
@Fqn('queue-bench.RelayReport')
export class RelayReport {
  /** Does nothing: the cost of the worker alone, taken off the adds. */
  idle(): Promise<void> {
    return Promise.resolve();
  }

  /** Adds `count` jobs to `queue`, each awaited before the next. */
  async addOneByOne(queue: string, count: number): Promise<void> {
    const connection = queues.get();
    for (let index = 0; index < count; index++) {
      await connection.add(queue, { data: { index } });
    }
  }

  /** Starts `count` adds to `queue` at once and awaits them all. */
  async addAtOnce(queue: string, count: number): Promise<void> {
    const connection = queues.get();
    await Promise.all(
      Array.from({ length: count }, (_, index) => connection.add(queue, { data: { index } })),
    );
  }
}
