import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { sourceHookTool } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues, type QueueSettings, type SourceOpened } from '@leyyo/queue';
import {
  QueuePgboss,
  QueuePgbossConfig,
  QueuePgbossSetup,
  type QueuePgbossConf,
  type QueuePgbossOptions,
} from '@leyyo/queue-pgboss';

/** QueuePgboss without a server: `open` and `disconnect` do nothing. */
class OfflinePgboss extends QueuePgboss {
  static override create(name?: string): QueuePgbossSetup {
    return new QueuePgbossSetup(
      name,
      (settings, n, library) => new OfflinePgboss(n, settings, library),
      QueuePgbossConfig,
    );
  }

  protected constructor(
    name: string,
    settings: QueueSettings<QueuePgbossOptions, QueuePgbossConf>,
    library: object | undefined,
  ) {
    super(name, settings, library);
  }

  protected override open(): Promise<void> {
    return Promise.resolve();
  }

  protected override disconnect(): Promise<void> {
    return Promise.resolve();
  }
}

const KEY = { id: 'k1', secret: 'queue-hook-key' };

afterEach(() => {
  queues.$testReset();
});

describe('hooks', () => {
  test('[queue-t148] the password of the config arrives as a digest, never in clear', async () => {
    const got: SourceOpened[] = [];
    queues.hook({ opened: (e) => void got.push(e) }, { digestKey: KEY });
    const queue = OfflinePgboss.create()
      .configure({
        host: 'db.local',
        database: 'app',
        user: 'leyyo',
        password: 'Foobar123!!',
        schema: 'jobs',
      })
      .attach();
    await queue.connect();
    await testTool.settle();
    testMatch.like(got[0], {
      area: 'queue',
      tech: 'pgboss',
      name: 'main',
      given: 'options',
      fields: { host: 'db.local', database: 'app', user: 'leyyo', schema: 'jobs' },
    });
    testMatch.same(got[0]?.fields['password'], sourceHookTool.digest('Foobar123!!', KEY));
    assert.ok(!JSON.stringify(got[0]).includes('Foobar123'));
    await queue.close();
  });
});
