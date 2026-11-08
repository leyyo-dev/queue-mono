import './guard.ts';

export { QUEUE_AWS_CONFIG, QueueAwsConfig, type QueueAwsOptions } from './config/aws.config.ts';
export { QueueAws, QueueAwsSetup, type QueueAwsNative } from './aws.ts';
// The only SQS client of the process; applications import it from here.
export * as sqs from '@aws-sdk/client-sqs';
