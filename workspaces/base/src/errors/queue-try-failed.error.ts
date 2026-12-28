import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A try of a job failed: what a driver gives its library to record, with only the FQN of the
 * handler's error as its message (`reason`), never the handler's message, which may hold the job's
 * data. A later try may still succeed.
 */
@ErrorDef(FQN, { message: '{{reason}}', internalParams: QUEUE_INTERNAL_PARAMS })
export class QueueTryFailedError extends BaseError {}
