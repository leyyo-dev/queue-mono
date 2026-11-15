import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { cache } from '@leyyo/cache';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import {
  QueueAuthenticationError,
  queues,
  QueueTimeoutError,
  QueueUnavailableError,
} from '@leyyo/queue';
import { QUEUE_BULLMQ_CONFIG, QueueBullmq, QueueBullmqConfig } from '@leyyo/queue-bullmq';

// Nothing listens here, so a connection the queue opens itself fails.
const NOWHERE = 'redis://127.0.0.1:1/0';

afterEach(() => {
  queues.$testReset();
  cache.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting', () => {
    const bull = QueueBullmq.create('early').configure({ url: NOWHERE }).attach();
    expect(bull.isConnected).toBe(false);
    expect(bull.hasProgress).toBe(true);
    expect(() => bull.native).toThrow(
      expect.objectContaining({ code: 'leyyo.queue.not-open' }) as DeveloperError,
    );
    expect(stereotypes.of(bull)?.sub).toBe('bullmq');
  });

  it('[3.1.2] connecting without the URL of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const bull = QueueBullmq.create('none').configure(QUEUE_BULLMQ_CONFIG).attach();
    await expect(bull.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] the config falls back to CACHE_IOREDIS_*, except the secret URL', () => {
    vi.stubEnv('CACHE_IOREDIS_URL', 'redis://cache:6379/0');
    vi.stubEnv('CACHE_IOREDIS_PREFIX', 'svc');
    vi.stubEnv('QUEUE_BULLMQ_URL', 'redis://jobs:6379/1');
    vi.stubEnv('QUEUE_BULLMQ_KEY_PREFIX', 'jobs');
    const bull = QueueBullmq.create().configure(QUEUE_BULLMQ_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(bull.$leyyo.options()).toMatchObject({
      url: 'redis://jobs:6379/1',
      prefix: 'svc',
      keyPrefix: 'jobs',
    });
  });

  it('[3.1.4] refused credentials and timed-out commands do not mark the connection down', () => {
    const bull = QueueBullmq.create('errors').configure({ url: NOWHERE }).attach();
    const map = (e: unknown): unknown =>
      (bull as unknown as { mapError: (e: unknown, op: string) => unknown }).mapError(e, 'add');
    expect(map(new Error('WRONGPASS invalid username-password pair'))).toBeInstanceOf(
      QueueAuthenticationError,
    );
    expect(map(new Error('NOPERM this user has no permissions'))).toBeInstanceOf(
      QueueAuthenticationError,
    );
    expect(map(new Error('Command timed out'))).toBeInstanceOf(QueueTimeoutError);
    expect(map(new Error('Connection is closed.'))).toBeInstanceOf(QueueUnavailableError);
  });

  it('[3.1.5] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
    const sealed = registry.get(Sealed);
    const fields: (keyof QueueBullmqConfig)[] = [
      'keyPrefix',
      'isBaggageTrusted',
      'retries',
      'retryDelayMs',
      'isBackoff',
      'jobTimeoutMs',
      'lockDurationMs',
      'maxStalledCount',
    ];
    expect(fields.filter((f) => registry.has(QueueBullmqConfig, sealed, f))).toEqual([
      'keyPrefix',
      'isBaggageTrusted',
    ]);
  });
});

describe('[3.2] sharing (dsr.5.5)', () => {
  it('[3.2.1] an attached ioredis connection with the same parameters is shared', async () => {
    const root = CacheIoredis.create('jobs').configure({ url: NOWHERE }).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const bull = QueueBullmq.create().configure({ url: NOWHERE, keyPrefix: 'x' }).attach();
    // Shared: the queue opens the root (its host may start later) and nothing of its own, so the
    // address that nothing listens on is never tried.
    await bull.connect();
    expect(opened).toHaveBeenCalledOnce();
    await bull.close();
  });

  it('[3.2.2] several matching connections stop the start', async () => {
    CacheIoredis.create('one').configure({ url: NOWHERE }).attach();
    CacheIoredis.create('two').configure({ url: NOWHERE }).attach();
    const bull = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    await expect(bull.connect()).rejects.toMatchObject({ code: 'leyyo.queue.ambiguous-share' });
  });

  it('[3.2.3] a connection with other parameters is not shared', async () => {
    CacheIoredis.create('other').configure({ url: NOWHERE, prefix: 'other' }).attach();
    const bull = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    await expect(bull.connect()).rejects.toBeDefined();
  });

  it('[3.2.4] a shared connection behind a proxy stops the start', async () => {
    const root = CacheIoredis.create('twem').configure({ url: NOWHERE }).proxy().attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const bull = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    const error = await testTool.rejectionOf(bull.connect());
    expect(error).toMatchObject({
      code: 'leyyo.queue.bullmq.proxy',
      params: expect.objectContaining({ connection: 'twem' }) as unknown,
    });
    expect((error as DeveloperError).params).toHaveProperty('hint');
    expect((error as DeveloperError).params).toHaveProperty('fix');
    // Refused before anything opens.
    expect(opened).not.toHaveBeenCalled();
    expect(bull.isConnected).toBe(false);
  });
});

describe('[3.3] queue names (hash tags)', () => {
  it('[3.3.1] a queue name with braces is refused before anything is sent', async () => {
    const bull = QueueBullmq.create('braces').configure({ url: NOWHERE }).attach();
    for (const queue of ['{orders}.send', 'orders.{send}', 'orders.send}']) {
      await expect(bull.add(queue, { data: 1 })).rejects.toMatchObject({
        code: 'leyyo.queue.invalid-queue',
      });
      await expect(bull.process({ queue, handler: () => Promise.resolve() })).rejects.toMatchObject(
        { code: 'leyyo.queue.invalid-queue' },
      );
    }
    expect(bull.isConnected).toBe(false);
  });
});

describe('[3.4] stalled jobs', () => {
  it('[3.4.1] lockDurationMs and maxStalledCount reach the worker; values out of range are refused', () => {
    const bull = QueueBullmq.create('stalls')
      .configure({ url: NOWHERE, lockDurationMs: 60_000, maxStalledCount: 2 })
      .attach();
    const stalls = (bull as unknown as { _stalls: () => object })._stalls.bind(bull);
    expect(stalls()).toEqual({ lockDuration: 60_000, maxStalledCount: 2 });
    const bad = QueueBullmq.create('bad-stalls')
      .configure({ url: NOWHERE, lockDurationMs: 10 })
      .attach();
    expect(() => (bad as unknown as { _stalls: () => object })._stalls()).toThrow(
      expect.objectContaining({ code: 'leyyo.queue.invalid-options' }) as DeveloperError,
    );
  });
});

describe('[3.5] finished jobs', () => {
  /** The keeps of a connection and the BullMQ options of a plain job. */
  function keepsOf(options: Record<string, unknown>): { keeps: object; opts: object } {
    const bull = QueueBullmq.create(`keeps${String(Math.random()).slice(2, 8)}`)
      .configure({ url: NOWHERE, ...options })
      .attach();
    const inner = bull as unknown as { _keeps(): object; _opts(job: object): object };
    return {
      keeps: inner._keeps(),
      opts: inner._opts({
        value: '{}',
        headers: {},
        delayMs: 0,
        priority: 0,
        retries: 0,
        retryDelayMs: 0,
        isBackoff: false,
      }),
    };
  }

  it('[3.5.1] completed jobs are kept a day (at most 1000), failed ones 7 days (at most 10000)', () => {
    const { keeps, opts } = keepsOf({});
    const expected = {
      removeOnComplete: { age: 86_400, count: 1000 },
      removeOnFail: { age: 604_800, count: 10_000 },
    };
    expect(keeps).toEqual(expected);
    expect(opts).toMatchObject(expected);
  });

  it('[3.5.2] the keeps are options of the connection; values out of range are refused', () => {
    const { keeps } = keepsOf({
      completedKeepSeconds: 3600,
      completedKeepCount: 10,
      failedKeepSeconds: 30 * 86_400,
      failedKeepCount: 50_000,
    });
    expect(keeps).toEqual({
      removeOnComplete: { age: 3600, count: 10 },
      removeOnFail: { age: 30 * 86_400, count: 50_000 },
    });
    for (const bad of [
      { completedKeepSeconds: -1 },
      { failedKeepCount: 1.5 },
      { failedKeepSeconds: 0 },
    ]) {
      expect(() => keepsOf(bad)).toThrow(
        expect.objectContaining({ code: 'leyyo.queue.invalid-options' }) as DeveloperError,
      );
      queues.$testReset();
    }
  });
});
