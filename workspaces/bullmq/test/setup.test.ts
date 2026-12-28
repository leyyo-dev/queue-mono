import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import type { EventEmitter } from 'node:events';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { cache, CacheServerError } from '@leyyo/cache';
import { CacheIoredis } from '@leyyo/cache-ioredis';
import {
  QueueAuthenticationError,
  QueueQuotaError,
  queues,
  QueueTimeoutError,
  QueueUnavailableError,
} from '@leyyo/queue';
import { QUEUE_BULLMQ_CONFIG, QueueBullmq, QueueBullmqConfig } from '@leyyo/queue-bullmq';
import { vitestKit } from '@leyyo/test/vitest';

// Nothing listens here, so a connection the queue opens itself fails.
const NOWHERE = 'redis://127.0.0.1:1/0';

afterEach(() => {
  queues.$testReset();
  cache.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('setup without a server', () => {
  test('[queue-t130] nothing works before connecting', () => {
    const bull = QueueBullmq.create('early').configure({ url: NOWHERE }).attach();
    assert.equal(bull.isConnected, false);
    assert.equal(bull.hasProgress, true);
    assert.throws(() => bull.native, testMatch.error({ code: 'leyyo.queue.not-open' }));
    assert.equal(stereotypes.of(bull)?.sub, 'bullmq');
  });

  test('[queue-t131] connecting without the URL of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const bull = QueueBullmq.create('none').configure(QUEUE_BULLMQ_CONFIG).attach();
    await assert.rejects(bull.connect(), ConfigLoadError);
  });

  test('[queue-t132] the config falls back to CACHE_IOREDIS_*, except the secret URL', () => {
    vi.stubEnv('CACHE_IOREDIS_URL', 'redis://cache:6379/0');
    vi.stubEnv('CACHE_IOREDIS_PREFIX', 'svc');
    vi.stubEnv('QUEUE_BULLMQ_URL', 'redis://jobs:6379/1');
    vi.stubEnv('QUEUE_BULLMQ_KEY_PREFIX', 'jobs');
    const bull = QueueBullmq.create().configure(QUEUE_BULLMQ_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(bull.$leyyo.options(), {
      url: 'redis://jobs:6379/1',
      prefix: 'svc',
      keyPrefix: 'jobs',
    });
  });

  test('[queue-t133] refused credentials and timed-out commands do not mark the connection down', () => {
    const bull = QueueBullmq.create('errors').configure({ url: NOWHERE }).attach();
    const map = (e: unknown): unknown =>
      (bull as unknown as { mapError: (e: unknown, op: string) => unknown }).mapError(e, 'add');
    assert.ok(
      map(new Error('WRONGPASS invalid username-password pair')) instanceof
        QueueAuthenticationError,
    );
    assert.ok(
      map(new Error('NOPERM this user has no permissions')) instanceof QueueAuthenticationError,
    );
    assert.ok(map(new Error('Command timed out')) instanceof QueueTimeoutError);
    assert.ok(map(new Error('Connection is closed.')) instanceof QueueUnavailableError);
  });

  test('[queue-t134] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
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
    testMatch.same(
      fields.filter((f) => registry.has(QueueBullmqConfig, sealed, f)),
      ['keyPrefix', 'isBaggageTrusted'],
    );
  });

  test('[queue-t135] a Redis limit (OOM, maxclients) is QueueQuotaError (429) and does not mark the connection down', () => {
    const bull = QueueBullmq.create('limits').configure({ url: NOWHERE }).attach();
    const map = (e: unknown): unknown =>
      (bull as unknown as { mapError: (e: unknown, op: string) => unknown }).mapError(e, 'add');
    const oom = map(new Error("OOM command not allowed when used memory > 'maxmemory'."));
    assert.ok(oom instanceof QueueQuotaError);
    assert.equal(oom.params['$status'], 429);
    assert.ok(map(new Error('ERR max number of clients reached')) instanceof QueueQuotaError);
    assert.ok(!(map(new Error('ERR unknown command')) instanceof QueueQuotaError));
  });
});

describe('sharing (dsr.5.5)', () => {
  test('[queue-t136] an attached ioredis connection with the same parameters is shared, also one that opens at start', async () => {
    const root = CacheIoredis.create('jobs').configure({ url: NOWHERE }).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const bull = QueueBullmq.create().configure({ url: NOWHERE, keyPrefix: 'x' }).attach();
    // Shared: the queue opens the root (its host may start later) and nothing of its own, so the
    // address that nothing listens on is never tried.
    await bull.connect();
    assert.equal(opened.mock.calls.length, 1);
    await bull.close();

    // `eager` says when the root opens, not to what: no connection parameter.
    queues.$testReset();
    cache.$testReset();
    const eager = CacheIoredis.create('jobs').configure({ url: NOWHERE, eager: true }).attach();
    const eagerOpened = vi.spyOn(eager, 'connect').mockResolvedValue();
    const second = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    await second.connect();
    assert.equal(eagerOpened.mock.calls.length, 1);
    await second.close();
  });

  test('[queue-t137] several matching connections stop the start', async () => {
    CacheIoredis.create('one').configure({ url: NOWHERE }).attach();
    CacheIoredis.create('two').configure({ url: NOWHERE }).attach();
    const bull = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    await assert.rejects(bull.connect(), testMatch.error({ code: 'leyyo.queue.ambiguous-share' }));
  });

  test('[queue-t138] a connection with other parameters is not shared', async () => {
    CacheIoredis.create('other').configure({ url: NOWHERE, prefix: 'other' }).attach();
    const bull = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    await assert.rejects(bull.connect(), QueueUnavailableError);
  });

  test('[queue-t386] a refused password fails the connect with the error of the queue, not of the cache', async () => {
    const refusal = new Error('WRONGPASS invalid username-password pair or user is disabled.');
    const connect = vi
      .spyOn(CacheIoredis.prototype, 'connect')
      .mockRejectedValue(CacheServerError.from(refusal, { connection: 'jobs', op: 'connect' }));
    try {
      const bull = QueueBullmq.create('refused').configure({ url: NOWHERE }).attach();
      const error = await testTool.rejectionOf(bull.connect());
      assert.ok(error instanceof QueueAuthenticationError);
      assert.equal(error.params['connection'], 'refused');
    } finally {
      connect.mockRestore();
    }
  });

  test('[queue-t139] a shared connection behind a proxy stops the start', async () => {
    const root = CacheIoredis.create('twem').configure({ url: NOWHERE }).proxy().attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const bull = QueueBullmq.create().configure({ url: NOWHERE }).attach();
    const error = await testTool.rejectionOf(bull.connect());
    testMatch.like(error, {
      code: 'leyyo.queue.bullmq.proxy',
      params: { connection: 'main', driver: 'bullmq', cache: 'twem' },
    });
    assert.ok('hint' in (error as DeveloperError).params);
    assert.ok('fix' in (error as DeveloperError).params);
    // Refused before anything opens.
    assert.equal(opened.mock.calls.length, 0);
    assert.equal(bull.isConnected, false);
  });
});

describe('queue names (hash tags)', () => {
  test('[queue-t140] a queue name with braces is refused before anything is sent', async () => {
    const bull = QueueBullmq.create('braces').configure({ url: NOWHERE }).attach();
    for (const queue of ['{orders}.send', 'orders.{send}', 'orders.send}']) {
      await assert.rejects(
        bull.add(queue, { data: 1 }),
        testMatch.error({
          code: 'leyyo.queue.invalid-queue',
        }),
      );
      await assert.rejects(
        bull.process({ queue, handler: () => Promise.resolve() }),
        testMatch.error({ code: 'leyyo.queue.invalid-queue' }),
      );
    }
    assert.equal(bull.isConnected, false);
  });
});

describe('stalled jobs', () => {
  test('[queue-t141] lockDurationMs and maxStalledCount reach the worker; values out of range are refused', () => {
    const bull = QueueBullmq.create('stalls')
      .configure({ url: NOWHERE, lockDurationMs: 60_000, maxStalledCount: 2 })
      .attach();
    const stalls = (bull as unknown as { _stalls: () => object })._stalls.bind(bull);
    testMatch.same(stalls(), { lockDuration: 60_000, maxStalledCount: 2 });
    const bad = QueueBullmq.create('bad-stalls')
      .configure({ url: NOWHERE, lockDurationMs: 10 })
      .attach();
    assert.throws(
      () => (bad as unknown as { _stalls: () => object })._stalls(),
      testMatch.error({ code: 'leyyo.queue.invalid-options' }),
    );
  });
});

describe('finished jobs', () => {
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

  test('[queue-t142] completed jobs are kept a day (at most 1000), failed ones 7 days (at most 10000)', () => {
    const { keeps, opts } = keepsOf({});
    const expected = {
      removeOnComplete: { age: 86_400, count: 1000 },
      removeOnFail: { age: 604_800, count: 10_000 },
    };
    testMatch.same(keeps, expected);
    testMatch.like(opts, expected);
  });

  test('[queue-t143] the keeps are options of the connection; values out of range are refused', () => {
    const { keeps } = keepsOf({
      completedKeepSeconds: 3600,
      completedKeepCount: 10,
      failedKeepSeconds: 30 * 86_400,
      failedKeepCount: 50_000,
    });
    testMatch.same(keeps, {
      removeOnComplete: { age: 3600, count: 10 },
      removeOnFail: { age: 30 * 86_400, count: 50_000 },
    });
    for (const bad of [
      { completedKeepSeconds: -1 },
      { failedKeepCount: 1.5 },
      { failedKeepSeconds: 0 },
    ]) {
      assert.throws(() => keepsOf(bad), testMatch.error({ code: 'leyyo.queue.invalid-options' }));
      queues.$testReset();
    }
  });
});

const liveUrl = testTool.envOf('QUEUE_BULLMQ')['url'];

describe.skipIf(liveUrl === undefined)('locks that cannot be renewed', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-bullmq',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  test('[queue-t144] a job whose lock BullMQ could not renew has its handler stopped (fencing)', async () => {
    const prefix = `f${String(process.pid)}x${String(Date.now())}`;
    const bull = QueueBullmq.create(prefix)
      .configure({ url: liveUrl ?? '', keyPrefix: prefix })
      .attach();
    await bull.connect();
    const reasons: unknown[] = [];
    const processor = await (
      bull as unknown as {
        work(options: object): Promise<{ stop(): Promise<void> }>;
      }
    ).work({
      queue: 'emails.send-fenced',
      concurrency: 1,
      onJob: (job: { leaseLost?: AbortSignal }) =>
        new Promise((resolve) => {
          job.leaseLost?.addEventListener('abort', () => {
            reasons.push(job.leaseLost?.reason as unknown);
            resolve({ isOk: false, error: job.leaseLost?.reason as unknown, isFinal: false });
          });
        }),
    });
    const [running] = [
      ...(
        bull as unknown as {
          _running: Set<{
            worker: EventEmitter & { processFn: (job: object) => Promise<unknown> };
          }>;
        }
      )._running,
    ];
    try {
      const run = (running?.worker.processFn ?? (() => Promise.resolve()))({
        id: 'j1',
        data: { h: {}, v: '{}' },
        attemptsMade: 0,
        opts: { attempts: 1 },
        updateProgress: () => Promise.resolve(),
      }).catch((e: unknown) => e);
      running?.worker.emit('lockRenewalFailed', ['j1']);
      await run;
      assert.equal(reasons.length, 1);
      assert.ok(reasons[0] instanceof QueueUnavailableError);
    } finally {
      await processor.stop();
      await bull.close();
    }
  });
  test('[queue-t145] a job whose lock is not renewed in time has its handler stopped before the lock ends', async () => {
    const prefix = `h${String(process.pid)}x${String(Date.now())}`;
    const bull = QueueBullmq.create(prefix)
      .configure({ url: liveUrl ?? '', keyPrefix: prefix, lockDurationMs: 2000 })
      .attach();
    await bull.connect();
    const lostAfter: number[] = [];
    const processor = await (
      bull as unknown as {
        work(options: object): Promise<{ stop(): Promise<void> }>;
      }
    ).work({
      queue: 'emails.send-unrenewed',
      concurrency: 1,
      onJob: (job: { leaseLost?: AbortSignal }) =>
        new Promise((resolve) => {
          const started = Date.now();
          job.leaseLost?.addEventListener('abort', () => {
            lostAfter.push(Date.now() - started);
            resolve({ isOk: false, error: job.leaseLost?.reason as unknown, isFinal: false });
          });
        }),
    });
    const [running] = [
      ...(
        bull as unknown as {
          _running: Set<{ worker: { processFn: (job: object) => Promise<unknown> } }>;
        }
      )._running,
    ];
    try {
      // Run past BullMQ, which never tracks it: as if every renewal of its lock hung.
      await (running?.worker.processFn ?? (() => Promise.resolve()))({
        id: 'j2',
        data: { h: {}, v: '{}' },
        attemptsMade: 0,
        opts: { attempts: 1 },
        updateProgress: () => Promise.resolve(),
      }).catch((e: unknown) => e);
      assert.equal(lostAfter.length, 1);
      // Within the lock (2 s), after its worst renewal gap (1.5 s).
      assert.ok((lostAfter[0] ?? 0) >= 1500 && (lostAfter[0] ?? 0) < 2000, String(lostAfter[0]));
    } finally {
      await processor.stop();
      await bull.close();
    }
  });

  test('[queue-t146] a job whose lock BullMQ renews runs past several lock durations untouched', async () => {
    const prefix = `r${String(process.pid)}x${String(Date.now())}`;
    const bull = QueueBullmq.create(prefix)
      .configure({ url: liveUrl ?? '', keyPrefix: prefix, lockDurationMs: 2000 })
      .attach();
    await bull.connect();
    const ended: boolean[] = [];
    const processor = await bull.process({
      queue: 'emails.send-long',
      handler: async (job) => {
        await testTool.settle(6000);
        ended.push(job.signal.aborted);
      },
    });
    try {
      await bull.add('emails.send-long', { data: {} });
      await vi.waitFor(
        () => {
          assert.equal(ended.length, 1);
        },
        { timeout: 15_000, interval: 200 },
      );
      testMatch.same(ended, [false]);
    } finally {
      await processor.stop();
      await bull.close();
    }
  }, 20_000);
});
