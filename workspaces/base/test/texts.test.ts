import { describe, expect, it } from 'vitest';
import {
  JobStateItems,
  QueueAuthenticationError,
  QueueBatchError,
  QueueJobInvalidError,
  QueueJobRejectedError,
  QueueTimeoutError,
  QueueUnavailableError,
} from '@leyyo/queue';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[4.1] en texts', () => {
  it('[4.1.1] every error class has a text', () => {
    const errors = texts['leyyo.queue.error'] ?? {};
    for (const cls of [
      QueueUnavailableError,
      QueueAuthenticationError,
      QueueTimeoutError,
      QueueJobRejectedError,
      QueueBatchError,
      QueueJobInvalidError,
    ]) {
      expect(errors[cls.name], cls.name).toBeTypeOf('string');
    }
  });

  it('[4.1.2] every job state has a text', () => {
    const states = texts['leyyo.queue.JobState'] ?? {};
    for (const state of JobStateItems) {
      expect(states[state], state).toBeTypeOf('string');
    }
  });
});
