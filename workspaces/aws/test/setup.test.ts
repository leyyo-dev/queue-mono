import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, DeveloperError, envSource, stereotypes } from '@leyyo/core';
import { queues } from '@leyyo/queue';
import { QUEUE_AWS_CONFIG, QueueAws } from '@leyyo/queue-aws';

afterEach(() => {
  config.$testReset();
  vi.unstubAllEnvs();
  queues.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting, and SQS says what it lacks', () => {
    const queue = QueueAws.create('early').configure({ region: 'us-east-1' }).attach();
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

describe('[3.2] config', () => {
  it('[3.2.1] QUEUE_AWS_* wins over the SDK variables, which are aliases', () => {
    // The keys themselves would win over their aliases.
    vi.stubEnv('QUEUE_AWS_REGION', undefined);
    vi.stubEnv('QUEUE_AWS_ENDPOINT', undefined);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    vi.stubEnv('AWS_ENDPOINT_URL_SQS', 'http://sqs:9324');
    vi.stubEnv('QUEUE_AWS_JOBS_REGION', 'eu-central-1');
    vi.stubEnv('QUEUE_AWS_RETRIES', '5');
    const main = QueueAws.create().configure(QUEUE_AWS_CONFIG).attach();
    const jobs = QueueAws.create('jobs').configure(QUEUE_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options()).toMatchObject({
      region: 'eu-west-1',
      endpoint: 'http://sqs:9324',
      retries: 5,
    });
    expect(jobs.$leyyo.options()).toMatchObject({ region: 'eu-central-1' });
  });
});
