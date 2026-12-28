import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The worker of a job stopped (its `stop()` or the connection's `close()`) while the job's handler
 * ran: the handler's signal is aborted with it, so a shutdown does not wait for the job's timeout.
 * The try fails and the job is tried again while tries are left (503).
 */
@ErrorDef(FQN, {
  message: 'The worker of the {{name}} queue on the {{connection}} connection stopped',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueWorkerStoppedError extends ServiceUnavailableError {}
