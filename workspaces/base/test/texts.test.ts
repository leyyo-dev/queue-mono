import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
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
});
