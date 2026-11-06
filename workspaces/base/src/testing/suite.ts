import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { asl, DeveloperError, messaging, ValidationError } from '@leyyo/core';
import type { Job, JobInfo, Queue } from '@leyyo/queue';

/** A connected queue for the suite, with how to clean up afterwards. */
export interface QueueSuiteTarget {
  readonly queue: Queue;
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
 * waits a second.
 */
export function queueSuite(file: number, create: QueueSuiteFactory, waitMs = 10_000): void {
  const n = String(file);
  const prefix = `t${String(process.pid)}x${String(Date.now())}`;
  const name = (job: string): string => `${prefix}.${job}`;
  let target: QueueSuiteTarget | undefined;
  let queue: Queue;

  /** Waits until the job is in the state and answers what the queue knows about it. */
  const settled = async (queueName: string, id: string, state: string): Promise<JobInfo> => {
    let info: JobInfo | undefined;
    await until(async () => {
      info = await queue.getJob(queueName, id);
      return info?.state === state;
    }, waitMs);
    if (info === undefined) {
      throw new Error('no job');
    }
    return info;
  };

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
      const info = await settled(queueName, id, 'completed');
      expect(got).toHaveLength(1);
      expect(got[0]).toMatchObject({ queue: queueName, id, data: { to: 'a' }, dataVersion: 2 });
      expect(got[0]?.attempt).toBe(1);
      expect(got[0]?.headers).toMatchObject({ tenant: 't1', 'correlation-id': 'corr-1' });
      expect(seen).toEqual(['corr-1', queueName, 1]);
      expect(info).toMatchObject({ queue: queueName, id, attempts: 1 });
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
      await new Promise((resolve) => setTimeout(resolve, 200));
      expect([...runs].sort()).toEqual([1, 2, 3, 4, 5, 6]);
      await Promise.all([one.stop(), two.stop()]);
    });

    it(`[${n}.1.3] knows no job it never had`, async () => {
      expect(await queue.getJob(name('send-mail'), randomUUID())).toBeUndefined();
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
      const info = await settled(queueName, id, 'completed');
      expect(attempts).toEqual([1, 2, 3]);
      expect(info.attempts).toBe(3);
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
      const info = await settled(queueName, id, 'failed');
      expect(info.attempts).toBe(2);
      expect(runs).toBe(2);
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
      const info = await settled(queueName, id, 'failed');
      expect(runs).toBe(1);
      expect(info.attempts).toBe(1);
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
      const id = await queue.add(queueName, { data: {}, delayMs: 1500 });
      expect((await queue.getJob(queueName, id))?.state).toBe('delayed');
      await settled(queueName, id, 'completed');
      expect(ranAt - addedAt).toBeGreaterThanOrEqual(1400);
      await processor.stop();
    });

    it(`[${n}.3.2] waiting jobs of a higher priority run first`, async () => {
      const queueName = name('build-report');
      const order: string[] = [];
      const ids = [
        await queue.add(queueName, { data: 'low', priority: 1 }),
        await queue.add(queueName, { data: 'high', priority: 900 }),
        await queue.add(queueName, { data: 'mid', priority: 50 }),
      ];
      const processor = await queue.process<string>({
        queue: queueName,
        handler: (job) => {
          order.push(job.data);
          return Promise.resolve();
        },
      });
      for (const id of ids) {
        await settled(queueName, id, 'completed');
      }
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
          await new Promise((resolve) => setTimeout(resolve, 300));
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
      const processor = await queue.process({
        queue: queueName,
        handler: async (job) => {
          try {
            await job.progress(40);
          } catch (e) {
            errors.push(e);
          }
        },
      });
      const id = await queue.add(queueName, { data: {} });
      const info = await settled(queueName, id, 'completed');
      if (queue.hasProgress) {
        expect(info.progress).toBe(40);
        expect(errors).toEqual([]);
      } else {
        expect(errors[0]).toBeInstanceOf(DeveloperError);
        expect((errors[0] as DeveloperError).code).toBe('leyyo.queue.no-progress');
      }
      await processor.stop();
    });
  });
}
