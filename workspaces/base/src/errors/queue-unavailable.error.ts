import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The queue server could not be reached, the connection broke or it failed a call; retrying later
 * may help. The only class that marks an optional connection down (503).
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} is unavailable ({{op}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueUnavailableError extends ServiceUnavailableError {}
