import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';

/**
 * One call ran out of time: a statement or a command timed out, a lock wait timed out. Retrying
 * later may help (504, `dsr.10.2`); the connection stays up. Throttling is `QueueQuotaError`.
 */
@ErrorDef({
  message: 'Queue connection {{queue}} did not finish the call in time ({{op}})',
  fqn: 'leyyo.queue.QueueTimeoutError',
})
export class QueueTimeoutError extends GatewayTimeoutError {}
