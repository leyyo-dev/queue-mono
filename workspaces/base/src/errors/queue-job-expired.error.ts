import { ErrorDef, GoneError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A job was taken after the deadline it was added with (`deadline` of `add`, its `Deadline`
 * header): it is not run, and no later try would be in time, so it fails for good, with this name
 * as its reason.
 */
@ErrorDef(FQN, {
  message: 'A job of the {{name}} queue is past its deadline ({{deadline}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueJobExpiredError extends GoneError {}
