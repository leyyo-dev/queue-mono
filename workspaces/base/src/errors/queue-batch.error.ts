import { BaseError, ErrorDef } from '@leyyo/core';

/**
 * The queue server took a batch but failed some of its jobs on its side (SQS entries without
 * `SenderFault`): only that call failed (500), retrying the jobs that were not added may help, and
 * the connection stays up.
 */
@ErrorDef({
  message: 'Queue connection {{queue}} failed some jobs of a batch ({{op}})',
  fqn: 'leyyo.queue.QueueBatchError',
})
export class QueueBatchError extends BaseError {}
