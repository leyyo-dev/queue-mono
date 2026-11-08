import { HookSet, type SourceHook } from '@leyyo/core';

/**
 * The hook of the queue connections (`docs/hooks.md` of leyyo/common-mono): told when a connection
 * opens (`opened`) and closes (`closed`). Attached with `queues.hook(...)`.
 */
export type QueueHook = SourceHook;

/** The hooks attached with `queues.hook(...)`; the base sends them its events. Not exported. */
export const queueHooks = new HookSet<QueueHook>('queue', '@leyyo/queue');
