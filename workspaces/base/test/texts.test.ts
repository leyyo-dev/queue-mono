import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { errorTexts } from '@leyyo/core';
import {
  JobStateItems,
  QueueAuthenticationError,
  QueueBatchError,
  QueueJobExpiredError,
  QueueJobInvalidError,
  QueueJobRejectedError,
  QueueQuotaError,
  QueueTryFailedError,
  QueueTimeoutError,
  QueueUnavailableError,
  QueueWorkerStoppedError,
} from '@leyyo/queue';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('en texts', () => {
  test('[queue-t128] every error class has a text', () => {
    const errors = texts['leyyo.queue.error'] ?? {};
    for (const cls of [
      QueueUnavailableError,
      QueueAuthenticationError,
      QueueTimeoutError,
      QueueJobRejectedError,
      QueueBatchError,
      QueueJobExpiredError,
      QueueJobInvalidError,
      QueueQuotaError,
      QueueWorkerStoppedError,
      QueueTryFailedError,
    ]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
  });

  test('[queue-t129] every job state has a text', () => {
    const states = texts['leyyo.queue.JobState'] ?? {};
    for (const state of JobStateItems) {
      assert.equal(typeof states[state], 'string', state);
    }
  });

  test('[queue-t353] a job past its deadline answers a caller with no connection, driver or queue, while the service reads them', () => {
    const error = new QueueJobExpiredError({
      connection: 'main',
      driver: 'bullmq',
      name: 'invoices',
      deadline: '2026-12-24T12:00:00.000Z',
    });
    assert.equal(error.params['name'], 'invoices');
    assert.equal(error.params['connection'], 'main');
    assert.ok(error.message.includes('invoices'));
    const json = error.toPublicJSON();
    assert.deepEqual(json.params, { deadline: '2026-12-24T12:00:00.000Z' });
    assert.equal(
      json.message,
      'A job of the queue is past its deadline (2026-12-24T12:00:00.000Z)',
    );
    assert.equal(errorTexts.localize(error), json.message);
  });

  test('[queue-t354] every error class of the package keeps the connection, driver and queue out of an answer', () => {
    const params = {
      connection: 'main',
      driver: 'bullmq',
      name: 'invoices',
      queue: 'invoices',
      op: 'send',
      reason: 'data-version',
    };
    for (const cls of [
      QueueAuthenticationError,
      QueueBatchError,
      QueueJobExpiredError,
      QueueJobInvalidError,
      QueueJobRejectedError,
      QueueQuotaError,
      QueueTryFailedError,
      QueueTimeoutError,
      QueueUnavailableError,
      QueueWorkerStoppedError,
    ]) {
      const error = new cls(params);
      assert.deepEqual(
        error.toPublicJSON().params,
        { op: 'send', reason: 'data-version' },
        cls.name,
      );
      assert.equal(error.params['name'], 'invoices', cls.name);
      const message = errorTexts.localize(error);
      for (const value of ['main', 'bullmq', 'invoices']) {
        assert.ok(!message.includes(value), `${cls.name}: ${message}`);
      }
      // A dropped name leaves a sentence that still reads: no double space, no "of on".
      assert.doesNotMatch(message, / {2}|\b(of|on|the) (of|on|is|has|within|cannot)\b/, cls.name);
    }
  });
});
