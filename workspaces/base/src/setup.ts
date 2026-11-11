import {
  attachGuard,
  connections,
  DeveloperError,
  sourceSettings,
  type ConfigClass,
  type ConfigRef,
  HookSet,
  type HookTransport,
  type TransportHookOptions,
} from '@leyyo/core';
import type { QueueHook } from './hooks.ts';
import { QUEUE_DEFAULT_NAME, type QueueBase, type QueueSettings } from './base.ts';
import { queues, type QueuePoolImpl } from './pool.ts';

// The pool with the methods the package uses itself.
const queuePool = queues as QueuePoolImpl;

/** Creates a queue connection from where its settings come from, its name and `.native(...)`. */
export type QueueFactory<D extends QueueBase, O extends object, C extends object, L> = (
  settings: QueueSettings<O, C>,
  name: string,
  native: L | undefined,
) => D;

/**
 * What only the packages of leyyo use of a setup (`nam.1.6`).
 * @internal
 */
export interface QueueSetupLeyyo<D extends QueueBase> {
  /**
   * Creates the queue without adding it to the pool, for a package that owns it: no
   * `attachGuard`, no name in `queues`; the package opens and closes it.
   * @throws {DeveloperError} `leyyo.queue.missing-options`, `leyyo.queue.no-config`,
   * `leyyo.queue.attached`.
   */
  build(): D;
}

/**
 * The setup of a queue connection: `.configure(...)` (required), `.native(...)`, `.optional()`
 * and `.hook(...)` (optional), `.attach()`. Each method but `.hook(...)` is called at most once; a setup is
 * attached once, and one left without `.attach()` is attached at the start. `L` is the type of the library's own
 * options.
 */
export class QueueSetup<D extends QueueBase, O extends object, C extends object = O, L = never> {
  private readonly _name: string;
  private readonly _create: QueueFactory<D, O, C, L>;
  private readonly _own: ConfigClass<C> | undefined;
  private _given: { readonly value: O | ConfigRef<C> } | undefined;
  private _native: { readonly value: L } | undefined;
  private _hooks: HookSet<QueueHook> | undefined;
  private _isUsed = false;
  private _isOptional = false;
  private _leyyo: QueueSetupLeyyo<D> | undefined;

  /**
   * Takes the name given to `create`, how the queue is made and the driver's own config class
   * (none for a driver without one).
   */
  constructor(
    name: string | undefined,
    create: QueueFactory<D, O, C, L>,
    own: ConfigClass<C> | undefined,
  ) {
    this._name = name ?? QUEUE_DEFAULT_NAME;
    this._create = create;
    this._own = own;
    attachGuard.check({
      kind: 'queue connection',
      name: this._name,
      owner: '@leyyo/queue',
      skipCreator: true,
    });
    queuePool.track(this);
  }

  /**
   * The settings of the connection: its options (`{ url, retries }`), or its config, read at
   * bootstrap from the environment and the config files: the FQN token (`QUEUE_BULLMQ_CONFIG`), the
   * config class, or an arrow returning it. A connection named other than `main` reads
   * `<PREFIX>_<NAME>_*` (`QUEUE_BULLMQ_JOBS_URL`).
   * @throws {DeveloperError} `leyyo.queue.repeated-option`, `leyyo.queue.attached`.
   */
  configure(value: O | ConfigRef<C>): this {
    this._assertOpen();
    this._assertOnce(this._given, 'configure');
    this._given = { value };
    return this;
  }

  /**
   * The library's own options, which no environment variable carries (TLS objects, credentials,
   * timeouts of the client). Leyyo's own settings win over them; the driver says which.
   * @throws {DeveloperError} `leyyo.queue.repeated-option`, `leyyo.queue.attached`.
   */
  native(options: L): this {
    this._assertOpen();
    this._assertOnce(this._native, 'native');
    this._native = { value: options };
    return this;
  }

  /**
   * Makes the connection optional: the application starts without it. When it cannot open, it is
   * logged once as down and tried again in the background; its calls fail at once with
   * `QueueUnavailableError` until it is back, and its workers start once it is back. Every
   * connection is required otherwise.
   * @throws {DeveloperError} `leyyo.queue.repeated-option`, `leyyo.queue.attached`.
   */
  optional(): this {
    this._assertOpen();
    this._assertOnce(this._isOptional ? true : undefined, 'optional');
    this._isOptional = true;
    connections.markOptional('queue', this._name);
    return this;
  }

  /**
   * A hook of this connection only, told when it opens and closes: an object of `QueueHook`, or a
   * transport whose `send` takes the events on `queue.opened` and `queue.closed`. Unlike the
   * other methods it may be called several times; each call adds a hook. A connection with
   * hooks of its own sends only to them, not to those of `queues.hook(...)` or of every data source,
   * unless one of those was attached with `override` (`docs/hooks.md` of leyyo/common-mono,
   * section 1.1). With a `digestKey`, secrets of the config go out as digests. Only the
   * application attaches.
   * @throws {DeveloperError} `leyyo.queue.attached`, `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(value: QueueHook | HookTransport, options?: TransportHookOptions): this {
    this._assertOpen();
    this._hooks ??= new HookSet<QueueHook>('queue', '@leyyo/queue');
    this._hooks.add(value, options);
    return this;
  }

  /**
   * Creates the queue and adds it to the pool; it opens at bootstrap.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package` (`attachGuard`), `leyyo.queue.missing-options` without
   * `.configure(...)`, `leyyo.queue.no-config`, `leyyo.queue.attached`,
   * `leyyo.queue.duplicate-name` and the checks of the queue.
   */
  attach(): D {
    this._assertOpen();
    attachGuard.check({ kind: 'queue connection', name: this._name, owner: '@leyyo/queue' });
    const queue = this._build();
    queuePool.add(this, queue);
    return queue;
  }

  /**
   * The view of the setup for the packages of leyyo.
   * @internal
   */
  get $leyyo(): QueueSetupLeyyo<D> {
    this._leyyo ??= {
      build: () => {
        this._assertOpen();
        const queue = this._build();
        queuePool.untrack(this);
        return queue;
      },
    };
    return this._leyyo;
  }

  /** Creates the queue from what the setup was given. */
  private _build(): D {
    if (this._given === undefined) {
      throw new DeveloperError(
        'leyyo.queue.missing-options',
        'A queue setup needs .configure(...) before .attach()',
        {
          name: this._name,
          method: 'configure',
          hint: 'A connection is built from its options or its config; without .configure(...) the setup has neither.',
          fix: `Configure the "${this._name}" setup before it is attached, e.g. ${this._name === QUEUE_DEFAULT_NAME ? 'QueueBullmq.configure(QUEUE_BULLMQ_CONFIG)' : `QueueBullmq.named('${this._name}').configure(QUEUE_BULLMQ_CONFIG)`} or .configure({ url }).`,
        },
      );
    }
    this._isUsed = true;
    const settings = sourceSettings.of(
      this._given.value,
      this._own,
      { area: 'queue', name: this._name },
      QUEUE_DEFAULT_NAME,
    );
    const built = this._create(settings, this._name, this._native?.value);
    if (this._hooks !== undefined) {
      built.$leyyo.setHooks(this._hooks);
    }
    return built;
  }

  private _assertOnce(value: unknown, method: string): void {
    if (value !== undefined) {
      throw new DeveloperError(
        'leyyo.queue.repeated-option',
        `.${method}() can be called once on a queue setup`,
        {
          method,
          name: this._name,
          hint: 'A setup takes its options and its native options once, so it is clear which apply; only .hook(...) repeats.',
          fix: `Merge the values into one .${method}(...) call on the "${this._name}" setup.`,
        },
      );
    }
  }

  private _assertOpen(): void {
    if (this._isUsed) {
      throw new DeveloperError(
        'leyyo.queue.attached',
        'This queue setup is already attached; create a new one',
        {
          name: this._name,
          hint: 'A setup builds its connection once; a call after that would not reach the connection.',
          fix: "Make every call on the setup before .attach(); for another connection create a new setup with another name: QueueBullmq.named('other').configure(...).",
        },
      );
    }
  }
}
