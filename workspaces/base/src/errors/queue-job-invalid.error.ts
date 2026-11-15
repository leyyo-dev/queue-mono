import { ErrorDef, UnprocessableContentError } from '@leyyo/core';

/**
 * A received job cannot be read as it is (a `data-version` header that is not a positive
 * integer): no try reads it better, so it fails for good, with this name as its reason.
 */
@ErrorDef({
  message: 'A job of queue {{name}} cannot be read ({{reason}})',
  fqn: 'leyyo.queue.QueueJobInvalidError',
})
export class QueueJobInvalidError extends UnprocessableContentError {}
