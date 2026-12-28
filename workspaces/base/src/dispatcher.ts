import {
  builtin,
  connections,
  container as globalContainer,
  defineEndpoint,
  defineHost,
  DeveloperError,
  messagingPolicyTool,
  parseInput,
  registry,
  stereotypes,
  type AnyClass,
  type Container,
  type IoOptions,
  type MessagingTarget,
  type UniversalDecorator,
  typeRecords,
} from '@leyyo/core';
import { QUEUE_DEFAULT_NAME, type AddInput, type AddOptions } from './base.ts';
import { queues } from './pool.ts';
import { queueRelay } from './relay.ts';
import { FQN } from './leyyo/namespace.ts';

/** Options of `@Dispatcher`. */
export interface DispatcherOptions {
  /** The queue connection it adds jobs to; `main` when left out. */
  readonly connection?: string;
}

/** Options of `@Enqueue`. */
export interface EnqueueSpec {
  /** The queue, by name or by its policy. */
  readonly queue: MessagingTarget;
  /** The version of the payload's shape; 1 by default. */
  readonly dataVersion?: number;
}

/**
 * What a caller of a dispatcher method may add to a job, and `tx`: the caller's SQL transaction,
 * so the job goes into the connection's outbox with the caller's records (`add` with `tx`).
 */
export type DispatchOptions = Omit<AddInput, 'data' | 'dataVersion'> & AddOptions;

declare module '@leyyo/core' {
  interface StereotypeMap {
    dispatcher: true;
  }
}

// The registry is global and tests load the package again, so it is defined once.
if (!stereotypes.has('dispatcher')) {
  stereotypes.define('dispatcher', {
    description: 'A class that adds jobs to queues',
    suffix: 'dispatcher',
    overrides: ['service', 'host'],
  });
}

const dispatcherDef = builtin(FQN.of('Dispatcher'), () =>
  defineHost<DispatcherOptions | undefined>({
    fqn: FQN.of('Dispatcher'),
    context: 'event-publisher',
    stereotype: 'dispatcher',
  }),
);

const enqueueDef = builtin(FQN.of('Enqueue'), () =>
  defineEndpoint<EnqueueSpec>({
    fqn: FQN.of('Enqueue'),
    context: 'event-publisher',
    validate: ({ queue, dataVersion }) => {
      if (dataVersion !== undefined && (!Number.isSafeInteger(dataVersion) || dataVersion < 1)) {
        throw new DeveloperError(
          'leyyo.queue.invalid-data-version',
          'A data version is a positive integer',
          {
            dataVersion,
            hint: 'The data version tells workers the shape of a job; it starts at 1 and grows with a breaking change.',
            fix: `Give a positive integer: @Enqueue('${messagingPolicyTool.nameOf(queue)}', { dataVersion: 2 }), or leave it out for 1.`,
          },
        );
      }
    },
  }),
);

/**
 * Makes the `@Enqueue` methods of a class add their data as jobs, the job side of a remote: the
 * data goes through `@Input`, then to the queue. The class is injectable.
 * ```ts
 * @Dispatcher()
 * export class MailDispatcher {
 *   @Enqueue('emails.send-welcome')
 *   @Input(SendWelcomeDto)
 *   sendWelcome(data: SendWelcomeDto, options?: DispatchOptions): Promise<string> {
 *     return enqueued(data, options);
 *   }
 * }
 * ```
 */
export const Dispatcher = dispatcherDef.factory(
  (options?: DispatcherOptions): UniversalDecorator<'class'> =>
    (value, context) => {
      dispatcherDef.decorate(options)(value, context);
      context.addInitializer(function (this: unknown) {
        install(this as AnyClass, options ?? {});
      });
    },
);

/**
 * A method of a `@Dispatcher` that adds its first argument as a job of the queue and answers the
 * job's id; the second argument takes the delay, priority, retries and headers
 * (`DispatchOptions`). Its body is replaced; write `return enqueued(data, options)`. The queue
 * may be given by its policy (`@Enqueue(SendWelcome)`); the producer is declared at bootstrap, and
 * a service outside the policy's writers is refused then.
 */
export const Enqueue = enqueueDef.factory(
  (queue: MessagingTarget, options: { dataVersion?: number } = {}) =>
    enqueueDef.decorate({ ...options, queue }),
);

/** The dispatchers of the process. */
export interface DispatcherPool {
  /**
   * Declares the queue of every `@Enqueue` method to its connection, so the central application
   * learns of the producers at start. `QueueHost` calls it at bootstrap, after the connections
   * open.
   * Only the `@Dispatcher` classes of `container` (the global one by default) are declared, so an
   * application with its own `classes` declares only its own.
   * With `connection`, only the dispatchers of the connection of that name are declared: the host
   * declares connection by connection, those of a connection attached after its bootstrap hook as
   * it is attached (record-39).
   * @throws {DeveloperError} `leyyo.queue.not-found`, `leyyo.core.messaging.not-allowed`.
   */
  declare(container?: Container, connection?: string): void;
  /**
   * The names of the connections the `@Dispatcher` classes of `container` (the global one by
   * default) add jobs to (`main` without one), attached or not, each once.
   */
  connections(container?: Container): readonly string[];
}

class DispatcherPoolImpl implements DispatcherPool {
  declare(container: Container = globalContainer, only?: string): void {
    for (const cls of container.classesBy(dispatcherDef)) {
      if (only !== undefined && this._connectionOf(cls) !== only) {
        continue;
      }
      const [host] = registry.decoratorsOf(cls, { def: dispatcherDef });
      const queue = queues.get((host?.options as DispatcherOptions | undefined)?.connection);
      // The class adds jobs to the connection (`usedBy` of /infra/ready).
      connections.find('queue', queue.name)?.use(cls.name);
      for (const entry of registry.decoratorsOf(cls, { def: enqueueDef })) {
        queue.declare((entry.options as EnqueueSpec).queue);
      }
    }
  }

  connections(container: Container = globalContainer): readonly string[] {
    return [...new Set(container.classesBy(dispatcherDef).map((cls) => this._connectionOf(cls)))];
  }

  /** The name of the connection a `@Dispatcher` class adds jobs to; `main` without one. */
  private _connectionOf(cls: AnyClass): string {
    const [host] = registry.decoratorsOf(cls, { def: dispatcherDef });
    return (host?.options as DispatcherOptions | undefined)?.connection ?? QUEUE_DEFAULT_NAME;
  }
}

/** The dispatchers of the process. */
export const dispatchers: DispatcherPool = new DispatcherPoolImpl();

/**
 * The body of an `@Enqueue` method, replaced by `@Dispatcher`; it takes the method's arguments, so
 * none of them is unused.
 * @throws {DeveloperError} `leyyo.queue.not-a-dispatcher` when it runs: the class has no
 * `@Dispatcher`.
 */
export function enqueued(...call: unknown[]): Promise<string> {
  throw new DeveloperError(
    'leyyo.queue.not-a-dispatcher',
    'An @Enqueue method runs only in a @Dispatcher class',
    {
      args: call.length,
      hint: '@Dispatcher replaces the body of every @Enqueue method of its class; without it this placeholder body runs.',
      fix: 'Add @Dispatcher() to the class of the @Enqueue method (@Dispatcher() export class MailDispatcher { ... }), and get the class by injection.',
    },
  );
}

/**
 * Writes the adding method of every `@Enqueue` member.
 * @throws {DeveloperError} `leyyo.queue.no-enqueue` when the class has none.
 */
function install(cls: AnyClass, options: DispatcherOptions): void {
  const entries = registry.decoratorsOf(cls, { def: enqueueDef });
  if (entries.length === 0) {
    throw new DeveloperError(
      'leyyo.queue.no-enqueue',
      `@Dispatcher ${cls.name} has no @Enqueue methods`,
      {
        target: cls.name,
        hint: 'A dispatcher adds jobs only through its @Enqueue methods; one without them adds nothing.',
        fix: `Add an @Enqueue('<domain>.<command>') method to ${cls.name} that returns enqueued(data, options), or remove @Dispatcher().`,
      },
    );
  }
  const inputDef = registry.find('leyyo.core.Input');
  const proto = cls.prototype as Record<string, unknown>;
  for (const entry of entries) {
    const member = entry.member ?? '';
    const spec = entry.options as EnqueueSpec;
    const [input] =
      inputDef === undefined ? [] : registry.decoratorsOf(cls, { def: inputDef, member });
    const given = (input?.options as IoOptions | undefined)?.type;
    // Without @Input the data is checked against the method's recorded input (types.json of
    // leyyo extract), as the receiver of the same type checks it; the record is read at the first send.
    let recorded: string | undefined | null = null;
    const checked = (data: unknown): unknown => {
      if (given === undefined && recorded === null) {
        const input = typeRecords.signatureOf(cls, member)?.input;
        recorded = input === 'void' || input === 'undefined' ? undefined : input;
      }
      const type = given ?? recorded ?? undefined;
      return type === undefined ? data : parseInput(data, type);
    };
    Object.defineProperty(proto, member, {
      // Async, so a failed check rejects like a failed add instead of throwing.
      value: async (data: unknown, dispatch: DispatchOptions = {}): Promise<string> => {
        const { tx, ...rest } = dispatch;
        const job: AddInput = {
          ...rest,
          data: checked(data),
          ...(spec.dataVersion === undefined ? {} : { dataVersion: spec.dataVersion }),
        };
        if (tx !== undefined) {
          // Into the outbox, in the caller's transaction (refused in an isolated worker).
          return await queues.get(options.connection).add(spec.queue, job, { tx });
        }
        // An isolated worker has no connection of its own: the main thread adds (common-1463).
        if (queueRelay.isActive) {
          const [id] = await queueRelay.add(options.connection, spec.queue, [job]);
          return id ?? '';
        }
        return await queues.get(options.connection).add(spec.queue, job);
      },
      writable: true,
      configurable: true,
    });
  }
}
