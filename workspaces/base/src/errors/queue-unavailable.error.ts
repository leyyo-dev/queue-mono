import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/** The queue server could not be reached or refused a call; retrying later may help. */
@ErrorDef({
  message: 'Queue connection {{queue}} is unavailable ({{op}})',
  fqn: 'leyyo.queue.QueueUnavailableError',
})
export class QueueUnavailableError extends ServiceUnavailableError {}
