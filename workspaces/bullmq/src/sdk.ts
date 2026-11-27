/**
 * The module of BullMQ the queue uses, for applications that need it:
 * `import { bullmq } from '@leyyo/queue-bullmq/sdk'`. Kept out of the main entry, so importing the
 * driver loads no BullMQ; the driver loads it when the connection opens.
 */
export * as bullmq from 'bullmq';
