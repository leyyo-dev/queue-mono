import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';

/** Whether the module of BullMQ was loaded. */
const library = vi.hoisted(() => ({ isLoaded: false }));

// A stand-in of BullMQ that tells when it is loaded.
vi.mock('bullmq', () => {
  library.isLoaded = true;
  return { Queue: () => undefined };
});

describe('the entries of the BullMQ driver', () => {
  test('[queue-t224] the main entry loads no BullMQ; BullMQ comes from /sdk', async () => {
    const driver = await import('@leyyo/queue-bullmq');
    assert.equal(typeof driver.QueueBullmq.create, 'function');
    assert.equal('bullmq' in driver, false);
    assert.equal(library.isLoaded, false);
    const entry = await import('@leyyo/queue-bullmq/sdk');
    assert.equal(typeof entry.bullmq.Queue, 'function');
    assert.equal(library.isLoaded, true);
  });
});
