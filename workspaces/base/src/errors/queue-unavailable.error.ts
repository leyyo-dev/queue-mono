import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/**
 * The queue server could not be reached, the connection broke or it failed a call; retrying later
 * may help. The only class that marks an optional connection down (503).
 */
@ErrorDef({
  message: 'Queue connection {{queue}} is unavailable ({{op}})',
  fqn: 'leyyo.queue.QueueUnavailableError',
})
export class QueueUnavailableError extends ServiceUnavailableError {}
