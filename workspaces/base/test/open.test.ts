import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { QueueUnavailableError, queues } from '@leyyo/queue';
import { SqlUnavailableError } from '@leyyo/sql';
import { FlakyQueue } from './fixtures/flaky.ts';

afterEach(async () => {
  for (const q of queues.list()) {
    await q.close();
  }
  connections.$testReset();
  queues.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('opening a connection', () => {
  test('[queue-t288] an open that fails on the connection of another area names the queue connection, with that error as its cause', async () => {
    config.load({ sources: [testTool.source()] });
    const queue = FlakyQueue.flaky('mails').configure({}).attach();
    queue.failOpen = new SqlUnavailableError({ connection: 'main', op: 'connect' });
    const error = await testTool.rejectionOf(queue.connect());
    assert.ok(error instanceof QueueUnavailableError);
    testMatch.like(error, {
      message: 'Queue connection mails is unavailable (connect)',
      params: { connection: 'mails', driver: 'memory', op: 'connect' },
    });
    assert.match(
      String(error.stack),
      /Caused by: SqlUnavailableError: SQL database main is unavailable/,
    );
  });
});
