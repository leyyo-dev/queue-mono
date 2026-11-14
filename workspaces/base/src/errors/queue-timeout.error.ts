import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';

/**
 * One call ran out of time, or the queue server throttled it: a statement or a command timed out,
 * a lock wait timed out, too many requests. Retrying later may help (504); the connection stays up.
 */
@ErrorDef({
  message: 'Queue connection {{queue}} did not finish the call in time ({{op}})',
  fqn: 'leyyo.queue.QueueTimeoutError',
})
export class QueueTimeoutError extends GatewayTimeoutError {}
