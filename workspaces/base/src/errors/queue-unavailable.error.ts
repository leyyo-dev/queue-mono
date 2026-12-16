import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The queue server could not be reached, the connection broke or it failed a call; retrying later
 * may help. The only class that marks an optional connection down (503).
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} is unavailable ({{op}})',
})
export class QueueUnavailableError extends ServiceUnavailableError {}
