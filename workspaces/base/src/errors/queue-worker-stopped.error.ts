import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The worker of a job stopped (its `stop()` or the connection's `close()`) while the job's handler
 * ran: the handler's signal is aborted with it, so a shutdown does not wait for the job's timeout.
 * The try fails and the job is tried again while tries are left (503).
 */
@ErrorDef(FQN, {
  message: 'The worker of queue {{name}} on connection {{connection}} stopped',
})
export class QueueWorkerStoppedError extends ServiceUnavailableError {}
