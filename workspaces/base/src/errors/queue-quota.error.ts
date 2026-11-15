import { ErrorDef, TooManyRequestsError } from '@leyyo/core';

/**
 * The queue server throttled a call or a quota of it was reached: too many requests, too many
 * connections, no memory left for new data. Retrying later or slower may help (429, `dsr.10.2`);
 * the connection stays up.
 */
@ErrorDef({
  message: 'Queue connection {{queue}} refused the call: a limit was reached ({{op}})',
  fqn: 'leyyo.queue.QueueQuotaError',
})
export class QueueQuotaError extends TooManyRequestsError {}
