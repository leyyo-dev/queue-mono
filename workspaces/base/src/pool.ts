import {
  DeveloperError,
  isolated,
  stereotypes,
  type HookTransport,
  type HookAddOptions,
  testResets,
  messagingCommandTool,
} from '@leyyo/core';
import { QUEUE_DEFAULT_NAME, type QueueBase } from './base.ts';
import { queueHooks, type QueueHook } from './hooks.ts';
import { QueueRelayStub } from './relay-stub.ts';

declare module '@leyyo/core' {
  interface StereotypeMap {
    queue: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('queue')) {
  stereotypes.define('queue', {
    description: 'A connection to a job queue system; the driver is its sub-kind',
  });
}

/** The queue connections of the process, by name. */
export interface QueuePool {
  /**
   * The connection of the name (`main` when none is given). In an isolated worker of `@leyyo/core`
   * a name the worker did not attach answers a stub of the main thread's connection of that name:
   * it opens nothing, and its adds and its calls on jobs (`listFailed`, `retryFailed`,
   * `removeFailed`, `findJob`, `cancel`) are made on the main thread (common-1683).
   * @throws {DeveloperError} `leyyo.queue.not-found` when there is none (on the main thread).
   */
  get(name?: string): QueueBase;
  /** The connection of the name, or `undefined`. */
  find(name?: string): QueueBase | undefined;
  /** Every connection, in the order they were attached. */
  list(): QueueBase[];
  /**
   * Attaches a hook, told when a connection opens and closes: an object of `QueueHook`, or a
   * transport whose `send` takes the events on `queue.opened` and `queue.closed`. With a
   * `digestKey`, secrets of the config (`@Secret()`) go out as digests; without it they are left
   * out. A connection with hooks of its own (`.hook(...)` of its setup) skips this one,
   * unless it was attached with `override`, which replaces them. Only the application attaches.
   * @throws {DeveloperError} `leyyo.core.pool.attach-in-construction`,
   * `leyyo.core.pool.attach-from-package`.
   */
  hook(hook: QueueHook | HookTransport, options?: HookAddOptions): void;
  /** Only for tests: forgets every connection, setup and hook without closing them. */
  $testReset(): void;
  /**
   * Members only leyyo packages use.
   * @internal
   */
  readonly $leyyo: QueuePoolLeyyo;
}

/**
 * The members of `QueuePool` only leyyo packages use: its `$leyyo` view.
 * @internal
 */
interface QueuePoolLeyyo {
  /** Remembers a setup until it is attached. */
  track(setup: object): void;

  /** Forgets a setup that was built outside the pool (`QueueSetup.$leyyo.build()`). */
  untrack(setup: object): void;

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.queue.duplicate-name`.
   */
  add(setup: object, connection: QueueBase): void;

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  verify(): void;
}

/** The pool with the methods the package uses itself; not exported from the package. */
class QueuePoolImpl implements QueuePool {
  private _view: QueuePoolLeyyo | undefined;

  /**
   * Members only leyyo packages use.
   * @internal
   */
  get $leyyo(): QueuePoolLeyyo {
    this._view ??= {
      track: (setup) => {
        this._track(setup);
      },
      untrack: (setup) => {
        this._untrack(setup);
      },
      add: (setup, connection) => {
        this._add(setup, connection);
      },
      verify: () => {
        this._verify();
      },
    };
    return this._view;
  }

  private readonly _connections = new Map<string, QueueBase>();
  private readonly _pending = new Set<object>();
  /** The stubs of the main thread's connections, in an isolated worker. */
  private readonly _stubs = new Map<string, QueueRelayStub>();

  get(name = QUEUE_DEFAULT_NAME): QueueBase {
    const found = this._connections.get(name);
    if (found === undefined && isolated.isWorker) {
      // The worker's pool is its own: the connection is the main thread's (common-1683).
      let stub = this._stubs.get(name);
      if (stub === undefined) {
        stub = new QueueRelayStub(name);
        this._stubs.set(name, stub);
      }
      return stub;
    }
    if (found === undefined) {
      throw new DeveloperError('leyyo.queue.not-found', 'No queue connection of this name', {
        name,
        hint: 'The pool holds only attached queue connections, by name (main without one); they are attached at bootstrap at the latest.',
        fix: `Create a setup of this name, e.g. QueueBullmq.named('${name}').configure(...), or ask for an attached name (the connection option of @Worker / @Dispatcher); read it after bootstrap.`,
      });
    }
    return found;
  }

  find(name = QUEUE_DEFAULT_NAME): QueueBase | undefined {
    return this._connections.get(name);
  }

  list(): QueueBase[] {
    return [...this._connections.values()];
  }

  hook(hook: QueueHook | HookTransport, options?: HookAddOptions): void {
    queueHooks.add(hook, options);
  }

  $testReset(): void {
    this._connections.clear();
    this._pending.clear();
    this._stubs.clear();
    queueHooks.$testReset();
  }

  /** Remembers a setup until it is attached. */
  private _track(setup: object): void {
    this._pending.add(setup);
  }

  /** Forgets a setup that was built outside the pool (`QueueSetup.$leyyo.build()`). */
  private _untrack(setup: object): void {
    this._pending.delete(setup);
  }

  /**
   * Adds an attached connection.
   * @throws {DeveloperError} `leyyo.queue.duplicate-name`.
   */
  private _add(setup: object, connection: QueueBase): void {
    this._pending.delete(setup);
    if (this._connections.has(connection.name)) {
      throw new DeveloperError(
        'leyyo.queue.duplicate-name',
        'A queue connection of this name is already attached',
        {
          name: connection.name,
          hint: 'Queue connections are told apart by their names; a second one with the same name could not be found again.',
          fix: `Create the "${connection.name}" setup once, or give the other one another name: ${connection.constructor.name}.named('other-name').configure(...).`,
        },
      );
    }
    this._connections.set(connection.name, connection);
    stereotypes.$leyyo.mark(connection, 'queue', { sub: connection.tech });
  }

  /**
   * Attaches every setup left without `.attach()`, in the order they were created; the host calls
   * it before it opens the connections.
   */
  private _verify(): void {
    for (const setup of [...this._pending]) {
      (setup as { attach(): unknown }).attach();
    }
  }
}

/** The queue connections of the process: `queues.get('main')`. */
export const queues: QueuePool = new QueuePoolImpl();

// The workers of every connection take the pause and resume of the hub, when HUB_MESSAGING_COMMANDS (of `@leyyo/app-hub`)
// names `queue` (leyyo/common-mono `docs/hooks.md`, section 7.4).
messagingCommandTool.register('queue', {
  pause: async (command) => {
    await Promise.all(queues.list().map((q) => q.$leyyo.pauseReaders(command)));
  },
  resume: async (command) => {
    await Promise.all(queues.list().map((q) => q.$leyyo.resumeReaders(command)));
  },
});

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.queue.queues', () => {
  queues.$testReset();
});
