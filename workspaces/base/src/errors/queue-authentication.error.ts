import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The queue server refused the credentials, the signature of the request or a grant the service
 * needs: a problem of the setup (500), not of the connection, so it never marks the connection down.
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} refused the credentials or a grant ({{op}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueAuthenticationError extends BaseError {}
