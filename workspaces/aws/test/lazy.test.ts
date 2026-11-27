import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { queues } from '@leyyo/queue';

/** Whether the SQS module of the SDK was loaded. */
const sdk = vi.hoisted(() => ({ isLoaded: false }));

// A stand-in of the SDK module that tells when it is loaded.
vi.mock('@aws-sdk/client-sqs', () => {
  sdk.isLoaded = true;
  return { ListQueuesCommand: () => undefined };
});

afterEach(() => {
  queues.$testReset();
  config.$testReset();
});

describe('the entries of the SQS driver', () => {
  test('[queue-t223] the main entry loads no SDK, also with QUEUE_AWS_EAGER and _LISTENERS read; the SDK comes from /sdk', async () => {
    const driver = await import('@leyyo/queue-aws');
    assert.equal(typeof driver.QueueAws.create, 'function');
    assert.equal('sqs' in driver, false);
    config.load({
      sources: [
        testTool.source({
          QUEUE_AWS_REGION: 'us-east-1',
          QUEUE_AWS_EAGER: 'true',
          QUEUE_AWS_LISTENERS: 'off',
        }),
      ],
    });
    const queue = driver.QueueAws.create().configure(driver.QUEUE_AWS_CONFIG).attach();
    assert.equal(queue.$leyyo.isEager(), true);
    assert.equal(queue.$leyyo.isListening(), false);
    assert.equal(sdk.isLoaded, false);
    const entry = await import('@leyyo/queue-aws/sdk');
    assert.equal(typeof entry.sqs.ListQueuesCommand, 'function');
    assert.equal(sdk.isLoaded, true);
  });
});
