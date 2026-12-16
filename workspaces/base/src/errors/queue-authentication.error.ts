import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The queue server refused the credentials, the signature of the request or a grant the service
 * needs: a problem of the setup (500), not of the connection, so it never marks the connection down.
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} refused the credentials or a grant ({{op}})',
})
export class QueueAuthenticationError extends BaseError {}
