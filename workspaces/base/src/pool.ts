import {
  DataSourcePoolImpl,
  DeveloperError,
  isolated,
  stereotypes,
  messagingCommandTool,
  messagingHookTool,
  type DataSourceClass,
  type DataSourcePool,
  type MessagingEndpointInput,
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

/**
 * The queue connections of the process, by name (the pool of `@leyyo/core`). In an isolated
 * worker of `@leyyo/core`, `get(name)` of a name the worker did not attach answers a stub of the
 * main thread's connection (common-1683): it opens nothing, and its adds and its calls on jobs
 * (`listFailed`, `retryFailed`, `removeFailed`, `findJob`, `cancel`) are made on the main thread;
 * `find` does not. On the main thread `get` throws
 * `leyyo.queue.not-found` when there is none. `hook(...)` takes a `QueueHook` or a transport of
 * `queue.opened` and `queue.closed`. A read attaches the setups left without `.attach()` first.
 */
export type QueuePool = DataSourcePool<QueueBase, QueueHook>;

/** The pool with the stubs of an isolated worker; not exported from the package. */
class QueuePoolImpl extends DataSourcePoolImpl<QueueBase, QueueHook> {
  /** The stubs of the main thread's connections, in an isolated worker. */
  private readonly _stubs = new Map<string, QueueRelayStub>();

  constructor() {
    super({
      hooks: queueHooks,
      resetKey: 'leyyo.queue.queues',
      onAdd: (connection) => {
        stereotypes.$leyyo.mark(connection, 'queue', { sub: connection.tech });
      },
      errors: {
        notFound: (name) =>
          new DeveloperError('leyyo.queue.not-found', 'No queue connection of this name', {
            name,
            hint: 'The pool holds only attached queue connections, by name (main without one); they are attached at bootstrap at the latest.',
            fix: `Create a setup of this name, e.g. QueueBullmq.named('${name}').configure(...), or ask for an attached name (the connection option of @Worker / @Dispatcher); read it after bootstrap.`,
          }),
        duplicateName: (connection) =>
          new DeveloperError(
            'leyyo.queue.duplicate-name',
            'A queue connection of this name is already attached',
            {
              name: connection.name,
              hint: 'Queue connections are told apart by their names; a second one with the same name could not be found again.',
              fix: `Create the "${connection.name}" setup once, or give the other one another name: ${connection.constructor.name}.named('other-name').configure(...).`,
            },
          ),
      },
    });
  }

  /**
   * The endpoints of the attached connections, for a hook attached after they were declared
   * (`messagingHookTool.registerSource`); it attaches no setup left without `.attach()`.
   */
  endpoints(): MessagingEndpointInput[] {
    return this.$leyyo.attached().flatMap((c) => c.$leyyo.endpoints());
  }

  override get(name?: string): QueueBase;
  override get<C extends QueueBase>(cls: DataSourceClass<C>, name?: string): C;
  override get<C extends QueueBase>(
    clsOrName?: string | DataSourceClass<C>,
    name?: string,
  ): QueueBase | C {
    if (typeof clsOrName !== 'string' && clsOrName !== undefined) {
      return super.get(clsOrName, name);
    }
    const given = clsOrName ?? QUEUE_DEFAULT_NAME;
    if (isolated.isWorker && super.find(given) === undefined) {
      // The worker's pool is its own: the connection is the main thread's (common-1683).
      let stub = this._stubs.get(given);
      if (stub === undefined) {
        stub = new QueueRelayStub(given);
        this._stubs.set(given, stub);
      }
      return stub;
    }
    return super.get(given);
  }

  override $testReset(): void {
    this._stubs.clear();
    super.$testReset();
  }
}

const queuePool = new QueuePoolImpl();

/** The queue connections of the process: `queues.get('main')`. */
export const queues: QueuePool = queuePool;

// A hook attached after the workers started and the producers were declared reads them again
// from the connections, which keep them anyway; without a hook nothing is read (leyyo/common-mono
// `docs/hooks.md`, section 7.1).
messagingHookTool.registerSource(queueHooks, () => queuePool.endpoints());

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
