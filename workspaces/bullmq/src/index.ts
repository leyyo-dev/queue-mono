import './guard.ts';

export {
  QUEUE_BULLMQ_CONFIG,
  QueueBullmqConfig,
  type QueueBullmqOptions,
} from './config/bullmq.config.ts';
export { QueueBullmq, QueueBullmqSetup, type QueueBullmqNative } from './bullmq.ts';
// The only BullMQ of the process; applications import it from here.
export * as bullmq from 'bullmq';
