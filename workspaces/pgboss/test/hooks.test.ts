import { afterEach, describe, expect, it } from 'vitest';
import { sourceHookTool } from '@leyyo/core';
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

/** Waits until the hooks' calls, which are not awaited, ran. */
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));

const KEY = { id: 'k1', secret: 'queue-hook-key' };

afterEach(() => {
  queues.$testReset();
});

describe('[5.1] hooks', () => {
  it('[5.1.1] the password of the config arrives as a digest, never in clear', async () => {
    const got: SourceOpened[] = [];
    queues.hook({ opened: (e) => void got.push(e) }, { digestKey: KEY });
    const queue = OfflinePgboss.create()
      .configure({
        host: 'db.local',
        database: 'app',
        user: 'yelmer',
        password: 'Fener77!!',
        schema: 'jobs',
      })
      .attach();
    await queue.connect();
    await settle();
    expect(got[0]).toMatchObject({
      area: 'queue',
      tech: 'pgboss',
      name: 'main',
      given: 'options',
      fields: { host: 'db.local', database: 'app', user: 'yelmer', schema: 'jobs' },
    });
    expect(got[0]?.fields['password']).toEqual(sourceHookTool.digest('Fener77!!', KEY));
    expect(JSON.stringify(got[0])).not.toContain('Fener77');
    await queue.close();
  });
});
