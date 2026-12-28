import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A received job cannot be read as it is (a `data-version` header that is not a positive
 * integer): no try reads it better, so it fails for good, with this name as its reason.
 */
@ErrorDef(FQN, {
  message: 'A job of the {{name}} queue cannot be read ({{reason}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueJobInvalidError extends UnprocessableContentError {}
