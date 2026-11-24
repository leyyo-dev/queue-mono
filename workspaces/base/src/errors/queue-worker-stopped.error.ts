import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/**
 * The worker of a job stopped (its `stop()` or the connection's `close()`) while the job's handler
 * ran: the handler's signal is aborted with it, so a shutdown does not wait for the job's timeout.
 * The try fails and the job is tried again while tries are left (503).
 */
@ErrorDef({
  message: 'The worker of queue {{name}} on connection {{queue}} stopped',
  fqn: 'leyyo.queue.QueueWorkerStoppedError',
})
export class QueueWorkerStoppedError extends ServiceUnavailableError {}
