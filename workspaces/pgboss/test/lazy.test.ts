import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';

/** Whether the module of pg-boss was loaded. */
const library = vi.hoisted(() => ({ isLoaded: false }));

// A stand-in of pg-boss that tells when it is loaded.
vi.mock('pg-boss', () => {
  library.isLoaded = true;
  return { PgBoss: () => undefined };
});

describe('the entries of the pg-boss driver', () => {
  test('[queue-t229] the main entry loads no pg-boss; pg-boss comes from /sdk', async () => {
    const driver = await import('@leyyo/queue-pgboss');
    assert.equal(typeof driver.QueuePgboss.create, 'function');
    assert.equal('pgboss' in driver, false);
    assert.equal(library.isLoaded, false);
    const entry = await import('@leyyo/queue-pgboss/sdk');
    assert.equal(typeof entry.pgboss.PgBoss, 'function');
    assert.equal(library.isLoaded, true);
  });
});
