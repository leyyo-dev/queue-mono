import { ErrorDef, TooManyRequestsError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { QUEUE_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The queue server throttled a call or a quota of it was reached: too many requests, too many
 * connections, no memory left for new data. Retrying later or slower may help (429, `dsr.10.2`);
 * the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Queue connection {{connection}} refused the call: a limit was reached ({{op}})',
  internalParams: QUEUE_INTERNAL_PARAMS,
})
export class QueueQuotaError extends TooManyRequestsError {}
