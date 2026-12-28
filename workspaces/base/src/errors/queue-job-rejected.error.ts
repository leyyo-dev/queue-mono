import { BadRequestError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The queue server refused jobs as they were sent: too large, an invalid body or attribute (SQS
 * entries with `SenderFault`). A fault of the caller (400); sending them again as they are fails
 * again, and the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} refused jobs as they were sent ({{op}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueJobRejectedError extends BadRequestError {}
