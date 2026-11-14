import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { asl, DeveloperError, messaging, ValidationError } from '@leyyo/core';
import type { Job, JobInfo, QueueBase } from '@leyyo/queue';

/** A connected queue for the suite, with how to clean up afterwards. */
export interface QueueSuiteTarget {
  readonly queue: QueueBase;
  readonly dispose?: () => Promise<void>;
}

/** Opens a queue connection; `prefix` is unique per call, so suites never share queues. */
export type QueueSuiteFactory = (prefix: string) => Promise<QueueSuiteTarget>;

/** Waits until the check passes or the time is up. */
async function until(check: () => boolean | Promise<boolean>, timeoutMs: number): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > end) {
      throw new Error('timed out');
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

/**
 * The behaviour every queue driver must have:
 * `queueSuite(2, async (prefix) => ({ queue: ..., dispose: ... }), 20_000)`. The suite closes the
 * connection at the end, before `dispose`. Retries wait 10 ms; a driver that counts in seconds
 * waits a second. A driver without job states (`hasJobState`), priorities (`hasPriority`) or
 * progress (`hasProgress`) is checked on what its handlers see and on the errors it must give.
 * The jobs of `<prefix>.unique-mail` carry unique keys; a driver that keys a queue by its setup
 * (pg-boss) sets that queue up for them.
 */
export function queueSuite(file: number, create: QueueSuiteFactory, waitMs = 10_000): void {
  const n = String(file);
  const prefix = `t${String(process.pid)}x${String(Date.now())}`;
  const name = (job: string): string => `${prefix}.${job}`;
  let target: QueueSuiteTarget | undefined;
  let queue: QueueBase;

  /**
   * Waits until the job is in the state and answers what the queue knows about it; `undefined` on
   * a driver without job states, where the tests check what the handler saw instead.
   */
  const settled = async (
    queueName: string,
    id: string,
    state: string,
  ): Promise<JobInfo | undefined> => {
    if (!queue.hasJobState) {
      return undefined;
    }
    let info: JobInfo | undefined;
    await until(async () => {
      info = await queue.getJob(queueName, id);
      return info?.state === state;
    }, waitMs);
    return info;
  };

  /** Waits a little longer, so a job that would run again has the time to. */
  const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

  beforeAll(async () => {
    target = await create(prefix);
    queue = target.queue;
  });

  afterAll(async () => {
    if (target === undefined) {
      return;
    }
    await queue.close();
    await target.dispose?.();
  });

  describe(`[${n}.1] add and run`, () => {
    it(`[${n}.1.1] runs the job with its data, version, headers and correlation id`, async () => {
      const queueName = name('send-mail');
      const got: Job<{ to: string }>[] = [];
      const seen: (string | number | undefined)[] = [];
      const processor = await queue.process<{ to: string }>({
        queue: queueName,
        handler: (job) => {
          got.push(job);
          seen.push(asl.correlationId, messaging.destination, messaging.attempt);
          return Promise.resolve();
        },
      });
      const id = await asl.run(
        'test',
        () =>
          queue.add(queueName, { data: { to: 'a' }, dataVersion: 2, headers: { tenant: 't1' } }),
        { correlationId: 'corr-1' },
      );
      await until(() => got.length === 1, waitMs);
      const info = await settled(queueName, id, 'completed');
      expect(got[0]).toMatchObject({ queue: queueName, id, data: { to: 'a' }, dataVersion: 2 });
      expect(got[0]?.attempt).toBe(1);
      expect(got[0]?.headers).toMatchObject({ tenant: 't1', 'correlation-id': 'corr-1' });
      expect(seen).toEqual(['corr-1', queueName, 1]);
      if (info !== undefined) {
        expect(info).toMatchObject({ queue: queueName, id, attempts: 1 });
      }
      expect(processor.queue).toBe(queueName);
      await processor.stop();
    });

    it(`[${n}.1.2] each job runs once, also with two workers`, async () => {
      const queueName = name('resize-image');
      const runs: number[] = [];
      const handler = (job: Job<number>): Promise<void> => {
        runs.push(job.data);
        return Promise.resolve();
      };
      const one = await queue.process<number>({ queue: queueName, handler });
      const two = await queue.process<number>({ queue: queueName, handler, concurrency: 2 });
      const ids = await queue.addMany(
        queueName,
        [1, 2, 3, 4, 5, 6].map((data) => ({ data })),
      );
      expect(new Set(ids).size).toBe(6);
      await until(() => runs.length >= 6, waitMs);
      await pause(200);
      expect([...runs].sort()).toEqual([1, 2, 3, 4, 5, 6]);
      await Promise.all([one.stop(), two.stop()]);
    });

    it(`[${n}.1.3] knows no job it never had, or says it cannot tell`, async () => {
      if (queue.hasJobState) {
        expect(await queue.getJob(name('send-mail'), randomUUID())).toBeUndefined();
      } else {
        await expect(queue.getJob(name('send-mail'), randomUUID())).rejects.toThrow(
          expect.objectContaining({ code: 'leyyo.queue.no-job-state' }),
        );
      }
    });
  });

  describe(`[${n}.2] failures`, () => {
    it(`[${n}.2.1] tries a failed job again until it passes`, async () => {
      const queueName = name('charge-card');
      const attempts: number[] = [];
      const processor = await queue.process({
        queue: queueName,
        handler: (job) => {
          attempts.push(job.attempt);
          return job.attempt < 3 ? Promise.reject(new Error('flaky')) : Promise.resolve();
        },
      });
      const id = await queue.add(queueName, { data: {}, retries: 3, retryDelayMs: 10 });
      await until(() => attempts.length === 3, waitMs);
      const info = await settled(queueName, id, 'completed');
      await pause(500);
      expect(attempts).toEqual([1, 2, 3]);
      expect(info?.attempts ?? 3).toBe(3);
      await processor.stop();
    });

    it(`[${n}.2.2] keeps a job as failed after its last try`, async () => {
      const queueName = name('call-partner');
      let runs = 0;
      const processor = await queue.process({
        queue: queueName,
        handler: () => {
          runs++;
          return Promise.reject(new Error('down'));
        },
      });
      const id = await queue.add(queueName, { data: {}, retries: 1, retryDelayMs: 10 });
      await until(() => runs === 2, waitMs);
      const info = await settled(queueName, id, 'failed');
      await pause(1500);
      expect(runs).toBe(2);
      expect(info?.attempts ?? 2).toBe(2);
      await processor.stop();
    });

    it(`[${n}.2.3] a validation error fails the job at once`, async () => {
      const queueName = name('import-row');
      let runs = 0;
      const processor = await queue.process({
        queue: queueName,
        handler: () => {
          runs++;
          return Promise.reject(new ValidationError({ field: 'row' }));
        },
      });
      const id = await queue.add(queueName, { data: {}, retries: 3, retryDelayMs: 10 });
      await until(() => runs === 1, waitMs);
      const info = await settled(queueName, id, 'failed');
      await pause(1500);
      expect(runs).toBe(1);
      expect(info?.attempts ?? 1).toBe(1);
      await processor.stop();
    });
  });

  describe(`[${n}.3] timing and order`, () => {
    it(`[${n}.3.1] a delayed job waits for its time`, async () => {
      const queueName = name('remind-user');
      let ranAt = 0;
      const processor = await queue.process({
        queue: queueName,
        handler: () => {
          ranAt = Date.now();
          return Promise.resolve();
        },
      });
      const addedAt = Date.now();
      const id = await queue.add(queueName, { data: {}, delayMs: 2000 });
      if (queue.hasJobState) {
        expect((await queue.getJob(queueName, id))?.state).toBe('delayed');
      }
      await until(() => ranAt > 0, waitMs);
      expect(ranAt - addedAt).toBeGreaterThanOrEqual(1900);
      await processor.stop();
    });

    it(`[${n}.3.2] waiting jobs of a higher priority run first, or priorities are refused`, async () => {
      const queueName = name('build-report');
      if (!queue.hasPriority) {
        await expect(queue.add(queueName, { data: 'high', priority: 1 })).rejects.toThrow(
          expect.objectContaining({ code: 'leyyo.queue.no-priority' }),
        );
        return;
      }
      const order: string[] = [];
      await queue.add(queueName, { data: 'low', priority: 1 });
      await queue.add(queueName, { data: 'high', priority: 900 });
      await queue.add(queueName, { data: 'mid', priority: 50 });
      const processor = await queue.process<string>({
        queue: queueName,
        handler: (job) => {
          order.push(job.data);
          return Promise.resolve();
        },
      });
      await until(() => order.length === 3, waitMs);
      expect(order).toEqual(['high', 'mid', 'low']);
      await processor.stop();
    });

    it(`[${n}.3.3] stopping a worker waits for its running job`, async () => {
      const queueName = name('export-data');
      let isDone = false;
      let isStarted = false;
      const processor = await queue.process({
        queue: queueName,
        handler: async () => {
          isStarted = true;
          await pause(300);
          isDone = true;
        },
      });
      await queue.add(queueName, { data: {} });
      await until(() => isStarted, waitMs);
      await processor.stop();
      expect(isDone).toBe(true);
    });
  });

  describe(`[${n}.4] progress`, () => {
    it(`[${n}.4.1] a job reports its progress, or the driver says it keeps none`, async () => {
      const queueName = name('encode-video');
      const errors: unknown[] = [];
      let isDone = false;
      const processor = await queue.process({
        queue: queueName,
        handler: async (job) => {
          try {
            await job.progress(40);
          } catch (e) {
            errors.push(e);
          }
          isDone = true;
        },
      });
      const id = await queue.add(queueName, { data: {} });
      await until(() => isDone, waitMs);
      const info = await settled(queueName, id, 'completed');
      if (queue.hasProgress) {
        expect(errors).toEqual([]);
        if (info !== undefined) {
          expect(info.progress).toBe(40);
        }
      } else {
        expect(errors[0]).toBeInstanceOf(DeveloperError);
        expect((errors[0] as DeveloperError).code).toBe('leyyo.queue.no-progress');
      }
      await processor.stop();
    });
  });

  describe(`[${n}.5] unique keys`, () => {
    it(`[${n}.5.1] a key adds a job once until it is finished, or the driver refuses keys`, async () => {
      const queueName = name('unique-mail');
      if (!queue.hasUniqueKey) {
        await expect(queue.add(queueName, { data: 1, key: 'user-1' })).rejects.toThrow(
          expect.objectContaining({ code: 'leyyo.queue.no-unique-key' }),
        );
        return;
      }
      const first = await queue.add(queueName, { data: 1, key: 'user-1' });
      const again = await queue.add(queueName, { data: 2, key: 'user-1' });
      const [batched] = await queue.addMany(queueName, [{ data: 3, key: 'user-1' }]);
      expect([again, batched]).toEqual([first, first]);
      const runs: number[] = [];
      const processor = await queue.process<number>({
        queue: queueName,
        handler: (job) => {
          runs.push(job.data);
          return Promise.resolve();
        },
      });
      await until(() => runs.length === 1, waitMs);
      await settled(queueName, first, 'completed');
      await pause(300);
      const later = await queue.add(queueName, { data: 4, key: 'user-1' });
      expect(later).not.toBe(first);
      await until(() => runs.length === 2, waitMs);
      expect(runs).toEqual([1, 4]);
      await processor.stop();
    });
  });

  describe(`[${n}.6] throttles`, () => {
    it(`[${n}.6.1] a throttled key adds one job for its window, also after it finished, or the driver refuses windows`, async () => {
      const queueName = name('send-digest');
      if (!queue.hasKeyWindows) {
        await expect(
          queue.add(queueName, { data: 1, key: 'user-1', throttleMs: 10_000 }),
        ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.queue.no-key-windows' }));
        return;
      }
      // A window counted in clock slots may start any moment; begin early in one.
      if (Date.now() % 10_000 > 6_000) {
        await pause(10_000 - (Date.now() % 10_000) + 100);
      }
      const first = await queue.add(queueName, { data: 1, key: 'user-1', throttleMs: 10_000 });
      const runs: number[] = [];
      const processor = await queue.process<number>({
        queue: queueName,
        handler: (job) => {
          runs.push(job.data);
          return Promise.resolve();
        },
      });
      await until(() => runs.length === 1, waitMs);
      await settled(queueName, first, 'completed');
      const again = await queue.add(queueName, { data: 2, key: 'user-1', throttleMs: 10_000 });
      expect(again).toBe(first);
      await pause(500);
      expect(runs).toEqual([1]);
      await processor.stop();
    }, 60_000);
  });

  describe(`[${n}.7] groups`, () => {
    it(`[${n}.7.1] a worker runs at most groupConcurrency jobs of one group, or the driver refuses groups`, async () => {
      const queueName = name('sync-tenant');
      if (!queue.hasGroups) {
        await expect(queue.add(queueName, { data: 'a', group: 'a' })).rejects.toThrow(
          expect.objectContaining({ code: 'leyyo.queue.no-groups' }),
        );
        await expect(
          queue.process({
            queue: queueName,
            groupConcurrency: 1,
            handler: () => Promise.resolve(),
          }),
        ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.queue.no-groups' }));
        return;
      }
      const active = new Map<string, number>();
      const most = new Map<string, number>();
      let done = 0;
      const processor = await queue.process<string>({
        queue: queueName,
        concurrency: 4,
        groupConcurrency: 1,
        handler: async (job) => {
          const now = (active.get(job.data) ?? 0) + 1;
          active.set(job.data, now);
          most.set(job.data, Math.max(most.get(job.data) ?? 0, now));
          await pause(300);
          active.set(job.data, now - 1);
          done++;
        },
      });
      await queue.addMany(queueName, [
        { data: 'a', group: 'a' },
        { data: 'a', group: 'a' },
        { data: 'a', group: 'a' },
        { data: 'b', group: 'b' },
      ]);
      await until(() => done === 4, waitMs * 2);
      expect(most.get('a')).toBe(1);
      await processor.stop();
    }, 60_000);
  });

  describe(`[${n}.8] rate limits`, () => {
    it(`[${n}.8.1] a worker starts at most max jobs in durationMs, or the driver refuses rate limits`, async () => {
      const queueName = name('call-api');
      const rateLimit = { max: 2, durationMs: 1000 };
      if (!queue.hasRateLimit) {
        await expect(
          queue.process({ queue: queueName, rateLimit, handler: () => Promise.resolve() }),
        ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.queue.no-rate-limit' }));
        return;
      }
      const startedAt: number[] = [];
      await queue.addMany(queueName, [{ data: 1 }, { data: 2 }, { data: 3 }, { data: 4 }]);
      const processor = await queue.process({
        queue: queueName,
        concurrency: 4,
        rateLimit,
        handler: () => {
          startedAt.push(Date.now());
          return Promise.resolve();
        },
      });
      await until(() => startedAt.length === 4, waitMs);
      expect((startedAt[2] ?? 0) - (startedAt[0] ?? 0)).toBeGreaterThanOrEqual(900);
      await processor.stop();
    }, 60_000);
  });

  describe(`[${n}.9] failed jobs`, () => {
    it(`[${n}.9.1] failed jobs are listed, tried again and removed, or the driver refuses them`, async () => {
      const queueName = name('render-pdf');
      if (!queue.hasFailedJobs) {
        await expect(queue.listFailed(queueName)).rejects.toThrow(
          expect.objectContaining({ code: 'leyyo.queue.no-failed-jobs' }),
        );
        return;
      }
      let isFailing = true;
      const runs: number[] = [];
      const processor = await queue.process<number>({
        queue: queueName,
        handler: (job) => {
          runs.push(job.data);
          return isFailing ? Promise.reject(new Error('broken')) : Promise.resolve();
        },
      });
      const [first = '', second = ''] = await queue.addMany(queueName, [
        { data: 1, retries: 0 },
        { data: 2, retries: 0 },
      ]);
      await until(async () => (await queue.listFailed(queueName)).pagination.total === 2, waitMs);
      const page = await queue.listFailed(queueName, { limit: 1, offset: 0 });
      expect(page.pagination).toEqual({ limit: 1, offset: 0, total: 2 });
      expect(page.items).toHaveLength(1);
      const all = await queue.listFailed(queueName, { limit: 500, offset: -3 });
      expect(all.pagination).toEqual({ limit: 100, offset: 0, total: 2 });
      expect(all.items.map((i) => i.id).sort()).toEqual([first, second].sort());
      expect(all.items.every((i) => i.queue === queueName && i.attempts === 1)).toBe(true);
      isFailing = false;
      await queue.retryFailed(queueName, [first, 'no-such-job']);
      await until(() => runs.filter((r) => r === 1).length === 2, waitMs);
      await settled(queueName, first, 'completed');
      await queue.removeFailed(queueName, [second]);
      await until(async () => (await queue.listFailed(queueName)).pagination.total === 0, waitMs);
      expect(runs.filter((r) => r === 2)).toHaveLength(1);
      await processor.stop();
    }, 60_000);

    it(`[${n}.9.2] a failed job keeps only the name of its error, also after a try again`, async () => {
      const queueName = name('render-invoice');
      if (!queue.hasFailedJobs) {
        return;
      }
      let tries = 0;
      const processor = await queue.process({
        queue: queueName,
        handler: () => {
          tries++;
          return Promise.reject(new Error('token s3cr3t-value of the job'));
        },
      });
      const id = await queue.add(queueName, { data: 1, retries: 1, retryDelayMs: 0 });
      await until(async () => (await queue.listFailed(queueName)).pagination.total === 1, waitMs);
      const { items } = await queue.listFailed(queueName);
      expect(tries).toBe(2);
      expect(items.map((i) => ({ id: i.id, attempts: i.attempts, reason: i.reason }))).toEqual([
        { id, attempts: 2, reason: 'Error' },
      ]);
      await processor.stop();
    }, 60_000);
  });

  describe(`[${n}.10] flows`, () => {
    it(`[${n}.10.1] a job of a flow runs after the jobs it depends on, or the driver refuses flows`, async () => {
      const queueName = name('build-bundle');
      const report = { queue: queueName, ref: 'report', data: 'report', dependsOn: ['a', 'b'] };
      const parts = [
        { queue: queueName, ref: 'a', data: 'a' },
        { queue: queueName, ref: 'b', data: 'b' },
      ];
      if (!queue.hasFlows) {
        await expect(queue.addFlow([report, ...parts])).rejects.toThrow(
          expect.objectContaining({ code: 'leyyo.queue.no-flows' }),
        );
        return;
      }
      await expect(
        queue.addFlow([
          report,
          ...parts,
          { queue: queueName, ref: 'c', data: 'c', dependsOn: ['a'] },
        ]),
      ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.queue.invalid-flow' }));
      const order: string[] = [];
      const processor = await queue.process<string>({
        queue: queueName,
        concurrency: 2,
        handler: (job) => {
          order.push(job.data);
          return Promise.resolve();
        },
      });
      const ids = await queue.addFlow([report, ...parts]);
      expect(Object.keys(ids).sort()).toEqual(['a', 'b', 'report']);
      await until(() => order.length === 3, waitMs * 2);
      expect(order[2]).toBe('report');
      await settled(queueName, ids['report'] ?? '', 'completed');
      await processor.stop();
    }, 60_000);
  });

  describe(`[${n}.11] debounce`, () => {
    it(`[${n}.11.1] adds of a debounced key run once, after the last add, with its data, or the driver refuses debounce`, async () => {
      const queueName = name('reindex-product');
      if (!queue.hasDebounce) {
        await expect(
          queue.add(queueName, { data: 1, key: 'product-1', debounceMs: 1000 }),
        ).rejects.toThrow(expect.objectContaining({ code: 'leyyo.queue.no-debounce' }));
        return;
      }
      const runs: { readonly id: string; readonly data: number; readonly at: number }[] = [];
      const processor = await queue.process<number>({
        queue: queueName,
        handler: (job) => {
          runs.push({ id: job.id, data: job.data, at: Date.now() });
          return Promise.resolve();
        },
      });
      const ids: string[] = [];
      for (const data of [1, 2, 3]) {
        ids.push(await queue.add(queueName, { data, key: 'product-1', debounceMs: 1500 }));
        await pause(400);
      }
      const lastAt = Date.now() - 400;
      if (queue.hasJobState) {
        expect((await queue.getJob(queueName, ids[2] ?? ''))?.state).toBe('delayed');
      }
      await until(() => runs.length === 1, waitMs);
      await pause(2500);
      expect(runs.map((r) => r.data)).toEqual([3]);
      expect(runs[0]?.id).toBe(ids[2]);
      expect((runs[0]?.at ?? 0) - lastAt).toBeGreaterThanOrEqual(1400);
      await settled(queueName, ids[2] ?? '', 'completed');
      await processor.stop();
    }, 60_000);

    it(`[${n}.11.2] an add while the debounced job runs starts a new job`, async () => {
      const queueName = name('rebuild-index');
      if (!queue.hasDebounce) {
        return;
      }
      const runs: { readonly id: string; readonly data: number }[] = [];
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      const processor = await queue.process<number>({
        queue: queueName,
        handler: async (job) => {
          runs.push({ id: job.id, data: job.data });
          if (job.data === 1) {
            await held;
          }
        },
      });
      const first = await queue.add(queueName, { data: 1, key: 'index-1', debounceMs: 500 });
      await until(() => runs.length === 1, waitMs);
      const during = await queue.add(queueName, { data: 2, key: 'index-1', debounceMs: 500 });
      expect(during).not.toBe(first);
      release();
      await until(() => runs.length === 2, waitMs);
      await pause(1500);
      expect(runs).toEqual([
        { id: first, data: 1 },
        { id: during, data: 2 },
      ]);
      await processor.stop();
    }, 60_000);

    it(`[${n}.11.3] a debounce needs a key and is no throttle`, async () => {
      const queueName = name('reindex-product');
      const code = (others: string): string =>
        queue.hasDebounce ? others : 'leyyo.queue.no-debounce';
      await expect(queue.add(queueName, { data: 1, debounceMs: 1000 })).rejects.toThrow(
        expect.objectContaining({ code: code('leyyo.queue.debounce-without-key') }),
      );
      await expect(
        queue.add(queueName, { data: 1, key: 'product-2', debounceMs: 1000, throttleMs: 1000 }),
      ).rejects.toThrow(
        expect.objectContaining({ code: code('leyyo.queue.debounce-with-throttle') }),
      );
    });
  });
}
