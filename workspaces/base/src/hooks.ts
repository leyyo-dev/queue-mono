import { HookSet, type MessagingHook } from '@leyyo/core';

/**
 * The hook of the queue connections (`docs/hooks.md` of leyyo/common-mono): told when a connection
 * opens (`opened`) and closes (`closed`), and of its endpoints (section 7): a worker declared and
 * observed, a producer observed. Attached with `queues.hook(...)`.
 */
export type QueueHook = MessagingHook;

/** The hooks attached with `queues.hook(...)`; the base sends them its events. Not exported. */
export const queueHooks = new HookSet<QueueHook>('queue', '@leyyo/queue');
