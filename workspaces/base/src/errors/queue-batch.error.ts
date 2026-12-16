import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The queue server took a batch but failed some of its jobs on its side (SQS entries without
 * `SenderFault`): only that call failed (500), retrying the jobs that were not added may help, and
 * the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} failed some jobs of a batch ({{op}})',
})
export class QueueBatchError extends BaseError {}
