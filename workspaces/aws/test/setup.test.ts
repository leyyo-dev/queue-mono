import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { queues } from '@leyyo/queue';
import { AwsSqsQueue } from '@leyyo/queue-aws';

afterEach(() => {
  queues.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting, and SQS says what it lacks', () => {
    const queue = AwsSqsQueue.create('early').sqs({ region: 'us-east-1' }).attach();
    expect(queue.isConnected).toBe(false);
    expect([queue.hasProgress, queue.hasPriority, queue.hasJobState, queue.hasUniqueKey]).toEqual([
      false,
      false,
      false,
      false,
    ]);
    expect(() => queue.native).toThrow(DeveloperError);
    expect(stereotypes.of(queue)?.sub).toBe('sqs');
  });
});
