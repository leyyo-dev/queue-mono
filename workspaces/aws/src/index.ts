import './guard.ts';

export { AwsSqsQueue, AwsSqsSetup, type AwsSqsSetupOptions } from './sqs.ts';
// The only SQS client of the process; applications import it from here.
export * as sqs from '@aws-sdk/client-sqs';
