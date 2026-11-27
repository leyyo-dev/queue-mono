/**
 * The SQS module of the AWS SDK the queue uses, for applications that need it:
 * `import { sqs } from '@leyyo/queue-aws/sdk'`. Kept out of the main entry, so importing the driver
 * loads no SDK; the driver loads it when the connection opens.
 */
export * as sqs from '@aws-sdk/client-sqs';
