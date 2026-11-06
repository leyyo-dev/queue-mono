import { attachGuard, DeveloperError } from '@leyyo/core';
import type { Queue, QueueOptions } from './queue.ts';
import { queues, type QueuePoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const queuePool = queues as QueuePoolImpl;

/** Options a queue setup collects, by setup method. */
export interface QueueSetupOptions {
  readonly queue?: QueueOptions;
}

/** Creates the connection from the collected options; a driver passes a closure over its constructor. */
export type QueueFactory<C extends Queue, O extends QueueSetupOptions> = (
  options: Readonly<Partial<O>>,
  name: string | undefined,
) => C;

/**
 * The setup of a queue connection: `.queue(...)`, the driver's own method, `.attach()`. Each
 * method is called at most once; a setup is attached once, and one never attached stops the start.
 */
export class QueueSetup<C extends Queue, O extends QueueSetupOptions = QueueSetupOptions> {
  private readonly _name: string | undefined;
  private readonly _create: QueueFactory<C, O>;
  private readonly _options: Partial<O> = {};
  private _isUsed = false;

  /** Takes the name given to `create` and how the connection is made. */
  constructor(name: string | undefined, create: QueueFactory<C, O>) {
    this._name = name;
    this._create = create;
    queuePool.track(this);
  }

  /** The Leyyo options every queue connection takes. */
  queue(options: QueueOptions): this {
    return this.set('queue', options);
  }

  /**
   * Creates the connection and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.queue.attached`,
   * `leyyo.queue.duplicate-name` and the checks of the connection.
   */
  attach(): C {
    this._assertOpen();
    attachGuard.check({
      kind: 'queue connection',
      name: this._name ?? 'default',
      owner: '@leyyo/queue',
    });
    this._isUsed = true;
    const connection = this._create(this._options, this._name);
    queuePool.add(this, connection);
    return connection;
  }

  /**
   * Stores the options of one setup method.
   * @throws {DeveloperError} `leyyo.queue.repeated-option`, `leyyo.queue.attached`.
   */
  protected set<K extends keyof O>(key: K, value: O[K]): this {
    this._assertOpen();
    if (Object.hasOwn(this._options, key)) {
      throw new DeveloperError(
        'leyyo.queue.repeated-option',
        `.${String(key)}() can be called once on a queue setup`,
        { method: String(key) },
      );
    }
    this._options[key] = value;
    return this;
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.queue.attached',
        'This queue setup is already attached; create a new one',
      );
    }
  }
}
