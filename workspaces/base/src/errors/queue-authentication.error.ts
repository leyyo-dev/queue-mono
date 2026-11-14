import { BaseError, ErrorDef } from '@leyyo/core';

/**
 * The queue server refused the credentials, the signature of the request or a grant the service
 * needs: a problem of the setup (500), not of the connection, so it never marks the connection down.
 */
@ErrorDef({
  message: 'Queue connection {{queue}} refused the credentials or a grant ({{op}})',
  fqn: 'leyyo.queue.QueueAuthenticationError',
})
export class QueueAuthenticationError extends BaseError {}
