import { afterEach, describe, expect, it } from 'vitest';
import { config } from '@leyyo/core';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import { QueueHost, queues } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

afterEach(() => {
  queues.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[8.1] health checks', () => {
  it('[8.1.1] every connection gets a non-critical check once @leyyo/app-infra is loaded', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = QueueMemory.create('main').configure({}).attach();
    const host = new QueueHost();
    await host.connect();
    const report = await health.check();
    expect(report.components['queue-main']).toMatchObject({ status: 'UP', critical: false });
    await main.close();
    await host.close();
  });
});
