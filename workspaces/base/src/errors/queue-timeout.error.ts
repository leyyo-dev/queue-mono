import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * One call ran out of time: a statement or a command timed out, a lock wait timed out. Retrying
 * later may help (504, `dsr.10.2`); the connection stays up. Throttling is `QueueQuotaError`.
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} did not finish the call in time ({{op}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueTimeoutError extends GatewayTimeoutError {}
