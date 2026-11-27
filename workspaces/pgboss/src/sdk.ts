/**
 * The module of pg-boss the queue uses, for applications that need it:
 * `import { pgboss } from '@leyyo/queue-pgboss/sdk'`. Kept out of the main entry, so importing the
 * driver loads no pg-boss; the driver loads it when the connection opens.
 */
export * as pgboss from 'pg-boss';
