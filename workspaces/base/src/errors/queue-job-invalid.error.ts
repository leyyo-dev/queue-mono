import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * A received job cannot be read as it is (a `data-version` header that is not a positive
 * integer): no try reads it better, so it fails for good, with this name as its reason.
 */
@ErrorDef(FQN, {
  message: 'A job of queue {{name}} cannot be read ({{reason}})',
})
export class QueueJobInvalidError extends UnprocessableContentError {}
