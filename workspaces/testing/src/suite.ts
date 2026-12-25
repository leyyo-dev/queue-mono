import { afterAll, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { randomUUID } from 'node:crypto';
import {
  asl,
  callDeadline,
  callHandler,
  DeveloperError,
  messaging,
  TooManyRequestsError,
  UnprocessableContentError,
  ValidationError,
} from '@leyyo/core';
import type { Job, JobInfo, QueueBase } from '@leyyo/queue';

/** A connected queue for the suite, with how to clean up afterwards. */
export interface QueueSuiteTarget {
  readonly queue: QueueBase;
  readonly dispose?: () => Promise<void>;
  /** The driver counts the waiting jobs of its workers (`WireProcessor.waiting`): the suite requires it. */
  readonly readsWaiting?: boolean;
}

/** The suites set up in this process, so two set up in one millisecond still differ. */
let suiteCount = 0;

/**
 * Opens a queue connection; `prefix` is `t<pid>x<ms>n<count>` (the count of suites in this
 * process), so suites of other processes, of other test runs or set up in the same millisecond get
 * queues of their own.
 */
export type QueueSuiteFactory = (prefix: string) => Promise<QueueSuiteTarget>;

/** Waits until the check passes or the time is up. */

/**
 * The behaviour every queue driver must have:
 * `queueSuite(2, async (prefix) => ({ queue: ..., dispose: ... }), 20_000)`. The suite closes the
 * connection at the end, before `dispose`. Retries wait 10 ms; a driver that counts in seconds
 * waits a second. A driver without job states (`hasJobState`), priorities (`hasPriority`),
 * progress (`hasProgress`) or cancel (`hasCancel`) is checked on what its handlers see and on the
 * errors it must give; a driver with a longest delay (`maxDelayMs`) on refusing a longer one.
 * The jobs of `<prefix>.unique-mail` carry unique keys; a driver that keys a queue by its setup
 * (pg-boss) sets that queue up for them.
 */
export function queueSuite(_file: number, create: QueueSuiteFactory, waitMs = 10_000): void {
  const prefix = `t${String(process.pid)}x${String(Date.now())}n${String(++suiteCount)}`;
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
    await testTool.until(
      async () => {
        info = await queue.findJob(queueName, id);
        return info?.state === state;
      },
      { timeoutMs: waitMs, intervalMs: 25 },
    );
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

  describe(`add and run`, () => {
    test(`[queue-t45] runs the job with its data, version, headers and correlation id`, async () => {
      const queueName = name('send-mail');
      const got: Job<{ to: string }>[] = [];
      const seen: (string | number | undefined)[] = [];
      const processor = await queue.process<{ to: string }>({
        queue: queueName,
        handler: (job) => {
          got.push(job);
          seen.push(
            asl.correlationId,
            messaging.destination,
            messaging.attempt,
            callHandler.source,
          );
          return Promise.resolve();
        },
      });
      const id = await asl.run(
        'test',
        () =>
          queue.add(queueName, { data: { to: 'a' }, dataVersion: 2, headers: { tenant: 't1' } }),
        { correlationId: 'corr-1' },
      );
      await testTool.until(() => got.length === 1, { timeoutMs: waitMs, intervalMs: 25 });
      const info = await settled(queueName, id, 'completed');
      testMatch.like(got[0], { queue: queueName, id, data: { to: 'a' }, dataVersion: 2 });
      assert.equal(got[0]?.attempt, 1);
      testMatch.like(got[0].headers, { tenant: 't1', 'correlation-id': 'corr-1' });
      testMatch.same(seen, ['corr-1', queueName, 1, queueName]);
      if (info !== undefined) {
        testMatch.like(info, { queue: queueName, id, attempts: 1 });
      }
      assert.equal(processor.queue, queueName);
      await processor.stop();
    });

    test(`[queue-t46] each job runs once, also with two workers`, async () => {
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
      assert.equal(new Set(ids).size, 6);
      await testTool.until(() => runs.length >= 6, { timeoutMs: waitMs, intervalMs: 25 });
      await pause(200);
      testMatch.same([...runs].sort(), [1, 2, 3, 4, 5, 6]);
      await Promise.all([one.stop(), two.stop()]);
    });

    test(`[queue-t47] knows no job it never had, or says it cannot tell`, async () => {
      if (queue.hasJobState) {
        assert.equal(await queue.findJob(name('send-mail'), randomUUID()), undefined);
      } else {
        await assert.rejects(
          queue.findJob(name('send-mail'), randomUUID()),
          testMatch.error({ code: 'leyyo.queue.no-job-state' }),
        );
      }
    });
  });

  describe(`workers of the pod`, () => {
    test(`[queue-t197] a worker is listed running, with the job in hand and the jobs waiting where the driver reads them`, async () => {
      const queueName = name('held-report');
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      let begun = 0;
      const processor = await queue.process<number>({
        queue: queueName,
        handler: async () => {
          begun++;
          await held;
        },
      });
      try {
        for (let i = 0; i < 4; i++) {
          await queue.add(queueName, { data: i });
        }
        await testTool.until(() => begun === 1, { timeoutMs: waitMs, intervalMs: 25 });
        const [state, ...others] = (await queue.workers()).filter((w) => w.queue === queueName);
        assert.equal(others.length, 0);
        testMatch.like(state, { status: 'running', handling: 1 });
        // The three behind the one in hand wait; a driver that cannot count them leaves it out.
        assert.ok(
          state?.waiting === undefined ? target?.readsWaiting !== true : state.waiting === 3,
          `waiting ${String(state?.waiting)}`,
        );
      } finally {
        release();
        await processor.stop();
      }
      assert.equal((await queue.workers()).filter((w) => w.queue === queueName).length, 0);
    });
  });

  describe(`failures`, () => {
    test(`[queue-t48] tries a failed job again until it passes`, async () => {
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
      await testTool.until(() => attempts.length === 3, { timeoutMs: waitMs, intervalMs: 25 });
      const info = await settled(queueName, id, 'completed');
      await pause(500);
      testMatch.same(attempts, [1, 2, 3]);
      assert.equal(info?.attempts ?? 3, 3);
      await processor.stop();
    });

    test(`[queue-t49] keeps a job as failed after its last try`, async () => {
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
      await testTool.until(() => runs === 2, { timeoutMs: waitMs, intervalMs: 25 });
      const info = await settled(queueName, id, 'failed');
      await pause(1500);
      assert.equal(runs, 2);
      assert.equal(info?.attempts ?? 2, 2);
      await processor.stop();
    });

    test(`[queue-t50] a validation error fails the job at once`, async () => {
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
      await testTool.until(() => runs === 1, { timeoutMs: waitMs, intervalMs: 25 });
      const info = await settled(queueName, id, 'failed');
      await pause(1500);
      assert.equal(runs, 1);
      assert.equal(info?.attempts ?? 1, 1);
      await processor.stop();
    });
  });

  describe(`deadlines`, () => {
    test(`[queue-t325] a job with a deadline ahead runs with its Deadline header and the time left as the deadline of its call`, async () => {
      const queueName = name('send-reminder');
      const seen: (string | number | undefined)[] = [];
      const processor = await queue.process({
        queue: queueName,
        handler: (job) => {
          seen.push(callDeadline.fromMessage(job.headers), callDeadline.remainingMs);
          return Promise.resolve();
        },
      });
      const id = await queue.add(queueName, { data: {}, deadline: Date.now() + 600_000 });
      await testTool.until(() => seen.length === 2, { timeoutMs: waitMs, intervalMs: 25 });
      await settled(queueName, id, 'completed');
      for (const leftMs of seen) {
        assert.ok(typeof leftMs === 'number' && leftMs > 0 && leftMs <= 600_000, String(leftMs));
      }
      await processor.stop();
    });

    test(`[queue-t326] a job taken after its deadline is not run and fails for good, with the name of the error where failed jobs are read`, async () => {
      const queueName = name('send-expired');
      let runs = 0;
      const processor = await queue.process({
        queue: queueName,
        handler: () => {
          runs++;
          return Promise.resolve();
        },
      });
      const id = await queue.add(queueName, {
        data: {},
        retries: 2,
        retryDelayMs: 10,
        deadline: new Date(Date.now() - 1000),
      });
      // A job in time, added after it, shows that the worker went past the expired one.
      const next = await queue.add(queueName, { data: {}, deadline: Date.now() + 600_000 });
      await testTool.until(() => runs === 1, { timeoutMs: waitMs, intervalMs: 25 });
      await settled(queueName, next, 'completed');
      const info = await settled(queueName, id, 'failed');
      await pause(1500);
      assert.equal(runs, 1);
      assert.equal(info?.state ?? 'failed', 'failed');
      if (queue.hasFailedJobs) {
        await testTool.until(
          async () => (await queue.listFailed(queueName)).pagination.total === 1,
          { timeoutMs: waitMs, intervalMs: 25 },
        );
        testMatch.same(
          (await queue.listFailed(queueName)).items.map((i) => ({ id: i.id, reason: i.reason })),
          [{ id, reason: 'leyyo.queue.QueueJobExpiredError' }],
        );
      }
      await processor.stop();
    }, 60_000);
  });

  describe(`final errors`, () => {
    test(`[queue-t313] an error of a client status fails the job at once; 429 is tried again`, async () => {
      const queueName = name('send-mail');
      const runs = { rejected: 0, throttled: 0 };
      const processor = await queue.process<{ kind: 'rejected' | 'throttled' }>({
        queue: queueName,
        handler: (job) => {
          runs[job.data.kind]++;
          return Promise.reject(
            job.data.kind === 'rejected'
              ? new UnprocessableContentError({ reason: 'no such user' })
              : new TooManyRequestsError(),
          );
        },
      });
      const rejected = await queue.add(queueName, {
        data: { kind: 'rejected' },
        retries: 3,
        retryDelayMs: 10,
      });
      await queue.add(queueName, { data: { kind: 'throttled' }, retries: 1, retryDelayMs: 10 });
      await testTool.until(() => runs.rejected === 1 && runs.throttled === 2, {
        timeoutMs: waitMs,
        intervalMs: 25,
      });
      const info = await settled(queueName, rejected, 'failed');
      await pause(1500);
      assert.equal(runs.rejected, 1);
      assert.equal(runs.throttled, 2);
      assert.equal(info?.attempts ?? 1, 1);
      // A job failed at its first try keeps its reason, as one that ran out of tries does.
      if (queue.hasFailedJobs) {
        const failed = (await queue.listFailed(queueName)).items.find((i) => i.id === rejected);
        assert.equal(failed?.reason, 'leyyo.core.UnprocessableContentError');
      }
      await processor.stop();
    }, 60_000);
  });

  describe(`timing and order`, () => {
    test(`[queue-t51] a delayed job waits for its time`, async () => {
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
        assert.equal((await queue.findJob(queueName, id))?.state, 'delayed');
      }
      await testTool.until(() => ranAt > 0, { timeoutMs: waitMs, intervalMs: 25 });
      assert.ok(ranAt - addedAt >= 1900);
      await processor.stop();
    });

    test(`[queue-t52] waiting jobs of a higher priority run first, or priorities are refused`, async () => {
      const queueName = name('build-report');
      if (!queue.hasPriority) {
        await assert.rejects(
          queue.add(queueName, { data: 'high', priority: 1 }),
          testMatch.error({ code: 'leyyo.queue.no-priority' }),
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
      await testTool.until(() => order.length === 3, { timeoutMs: waitMs, intervalMs: 25 });
      testMatch.same(order, ['high', 'mid', 'low']);
      await processor.stop();
    });

    test(`[queue-t53] stopping a worker waits for its running job`, async () => {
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
      await testTool.until(() => isStarted, { timeoutMs: waitMs, intervalMs: 25 });
      await processor.stop();
      assert.equal(isDone, true);
    });
  });

  describe(`longest delay and cancel`, () => {
    test(`[queue-t202] a delay longer than the driver keeps is refused when the job is added`, async () => {
      const queueName = name('remind-later');
      const max = queue.maxDelayMs;
      if (max === undefined) {
        // No limit: a long delay is taken (and cancelled where the driver can).
        const id = await queue.add(queueName, { data: {}, delayMs: 86_400_000 });
        assert.ok(id.length > 0);
        if (queue.hasCancel) {
          assert.equal(await queue.cancel(queueName, id), true);
        }
        return;
      }
      await assert.rejects(
        queue.add(queueName, { data: {}, delayMs: max + 1 }),
        testMatch.error({ code: 'leyyo.queue.delay-too-long' }),
      );
    });

    test(`[queue-t203] a cancelled delayed job never runs and frees its key, or the driver refuses cancel`, async () => {
      const queueName = name('expire-offer');
      if (!queue.hasCancel) {
        await assert.rejects(
          queue.cancel(queueName, randomUUID()),
          testMatch.error({ code: 'leyyo.queue.no-cancel' }),
        );
        return;
      }
      let runs = 0;
      const processor = await queue.process({
        queue: queueName,
        handler: () => {
          runs++;
          return Promise.resolve();
        },
      });
      try {
        const id = await queue.add(queueName, { data: {}, delayMs: 1500 });
        assert.equal(await queue.cancel(queueName, id), true);
        assert.equal(await queue.cancel(queueName, id), false);
        assert.equal(await queue.cancel(queueName, randomUUID()), false);
        if (queue.hasJobState) {
          assert.equal(await queue.findJob(queueName, id), undefined);
        }
        await pause(2000);
        assert.equal(runs, 0);
      } finally {
        await processor.stop();
      }
      if (queue.hasUniqueKey) {
        const keyed = name('unique-mail');
        const first = await queue.add(keyed, { data: {}, key: 'offer-1', delayMs: 60_000 });
        assert.equal(await queue.cancel(keyed, first), true);
        const second = await queue.add(keyed, { data: {}, key: 'offer-1', delayMs: 60_000 });
        assert.notEqual(second, first);
        assert.equal(await queue.cancel(keyed, second), true);
      }
    });

    test(`[queue-t204] a cancel leaves a job that runs, which finishes`, async () => {
      if (!queue.hasCancel) {
        return;
      }
      const queueName = name('close-account');
      let release: () => void = () => undefined;
      const held = new Promise<void>((resolve) => {
        release = resolve;
      });
      let isStarted = false;
      let isDone = false;
      const processor = await queue.process({
        queue: queueName,
        handler: async () => {
          isStarted = true;
          await held;
          isDone = true;
        },
      });
      try {
        const id = await queue.add(queueName, { data: {} });
        await testTool.until(() => isStarted, { timeoutMs: waitMs, intervalMs: 25 });
        assert.equal(await queue.cancel(queueName, id), false);
        release();
        await testTool.until(() => isDone, { timeoutMs: waitMs, intervalMs: 25 });
        await settled(queueName, id, 'completed');
      } finally {
        release();
        await processor.stop();
      }
    });
  });

  describe(`progress`, () => {
    test(`[queue-t54] a job reports its progress, or the driver says it keeps none`, async () => {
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
      await testTool.until(() => isDone, { timeoutMs: waitMs, intervalMs: 25 });
      const info = await settled(queueName, id, 'completed');
      if (queue.hasProgress) {
        testMatch.same(errors, []);
        if (info !== undefined) {
          assert.equal(info.progress, 40);
        }
      } else {
        assert.ok(errors[0] instanceof DeveloperError);
        assert.equal(errors[0].code, 'leyyo.queue.no-progress');
      }
      await processor.stop();
    });
  });

  describe(`unique keys`, () => {
    test(`[queue-t55] a key adds a job once until it is finished, or the driver refuses keys`, async () => {
      const queueName = name('unique-mail');
      if (!queue.hasUniqueKey) {
        await assert.rejects(
          queue.add(queueName, { data: 1, key: 'user-1' }),
          testMatch.error({ code: 'leyyo.queue.no-unique-key' }),
        );
        return;
      }
      const first = await queue.add(queueName, { data: 1, key: 'user-1' });
      const again = await queue.add(queueName, { data: 2, key: 'user-1' });
      const [batched] = await queue.addMany(queueName, [{ data: 3, key: 'user-1' }]);
      testMatch.same([again, batched], [first, first]);
      const runs: number[] = [];
      const processor = await queue.process<number>({
        queue: queueName,
        handler: (job) => {
          runs.push(job.data);
          return Promise.resolve();
        },
      });
      await testTool.until(() => runs.length === 1, { timeoutMs: waitMs, intervalMs: 25 });
      await settled(queueName, first, 'completed');
      await pause(300);
      const later = await queue.add(queueName, { data: 4, key: 'user-1' });
      assert.notEqual(later, first);
      await testTool.until(() => runs.length === 2, { timeoutMs: waitMs, intervalMs: 25 });
      testMatch.same(runs, [1, 4]);
      await processor.stop();
    });
  });

  describe(`throttles`, () => {
    test(`[queue-t56] a throttled key adds one job for its window, also after it finished, or the driver refuses windows`, async () => {
      const queueName = name('send-digest');
      if (!queue.hasKeyWindows) {
        await assert.rejects(
          queue.add(queueName, { data: 1, key: 'user-1', throttleMs: 10_000 }),
          testMatch.error({ code: 'leyyo.queue.no-key-windows' }),
        );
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
      await testTool.until(() => runs.length === 1, { timeoutMs: waitMs, intervalMs: 25 });
      await settled(queueName, first, 'completed');
      const again = await queue.add(queueName, { data: 2, key: 'user-1', throttleMs: 10_000 });
      assert.equal(again, first);
      await pause(500);
      testMatch.same(runs, [1]);
      await processor.stop();
    }, 60_000);
  });

  describe(`groups`, () => {
    test(`[queue-t57] a worker runs at most groupConcurrency jobs of one group, or the driver refuses groups`, async () => {
      const queueName = name('sync-tenant');
      if (!queue.hasGroups) {
        await assert.rejects(
          queue.add(queueName, { data: 'a', group: 'a' }),
          testMatch.error({ code: 'leyyo.queue.no-groups' }),
        );
        await assert.rejects(
          queue.process({
            queue: queueName,
            groupConcurrency: 1,
            handler: () => Promise.resolve(),
          }),
          testMatch.error({ code: 'leyyo.queue.no-groups' }),
        );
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
      await testTool.until(() => done === 4, { timeoutMs: waitMs * 2, intervalMs: 25 });
      assert.equal(most.get('a'), 1);
      await processor.stop();
    }, 60_000);
  });

  describe(`rate limits`, () => {
    test(`[queue-t58] a worker starts at most max jobs in durationMs, or the driver refuses rate limits`, async () => {
      const queueName = name('call-api');
      const rateLimit = { max: 2, durationMs: 1000 };
      if (!queue.hasRateLimit) {
        await assert.rejects(
          queue.process({ queue: queueName, rateLimit, handler: () => Promise.resolve() }),
          testMatch.error({ code: 'leyyo.queue.no-rate-limit' }),
        );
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
      await testTool.until(() => startedAt.length === 4, { timeoutMs: waitMs, intervalMs: 25 });
      assert.ok((startedAt[2] ?? 0) - (startedAt[0] ?? 0) >= 900);
      await processor.stop();
    }, 60_000);
  });

  describe(`failed jobs`, () => {
    test(`[queue-t59] failed jobs are listed, tried again and removed, or the driver refuses them`, async () => {
      const queueName = name('render-pdf');
      if (!queue.hasFailedJobs) {
        await assert.rejects(
          queue.listFailed(queueName),
          testMatch.error({ code: 'leyyo.queue.no-failed-jobs' }),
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
      await testTool.until(async () => (await queue.listFailed(queueName)).pagination.total === 2, {
        timeoutMs: waitMs,
        intervalMs: 25,
      });
      const page = await queue.listFailed(queueName, { limit: 1, offset: 0 });
      testMatch.same(page.pagination, { limit: 1, offset: 0, total: 2 });
      assert.equal(page.items.length, 1);
      const all = await queue.listFailed(queueName, { limit: 500, offset: -3 });
      testMatch.same(all.pagination, { limit: 100, offset: 0, total: 2 });
      testMatch.same(all.items.map((i) => i.id).sort(), [first, second].sort());
      assert.equal(
        all.items.every((i) => i.queue === queueName && i.attempts === 1),
        true,
      );
      isFailing = false;
      await queue.retryFailed(queueName, [first, 'no-such-job']);
      await testTool.until(() => runs.filter((r) => r === 1).length === 2, {
        timeoutMs: waitMs,
        intervalMs: 25,
      });
      await settled(queueName, first, 'completed');
      await queue.removeFailed(queueName, [second]);
      await testTool.until(async () => (await queue.listFailed(queueName)).pagination.total === 0, {
        timeoutMs: waitMs,
        intervalMs: 25,
      });
      assert.equal(runs.filter((r) => r === 2).length, 1);
      await processor.stop();
    }, 60_000);

    test(`[queue-t60] a failed job keeps only the name of its error, also after a try again`, async () => {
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
      await testTool.until(async () => (await queue.listFailed(queueName)).pagination.total === 1, {
        timeoutMs: waitMs,
        intervalMs: 25,
      });
      const { items } = await queue.listFailed(queueName);
      assert.equal(tries, 2);
      testMatch.same(
        items.map((i) => ({ id: i.id, attempts: i.attempts, reason: i.reason })),
        [{ id, attempts: 2, reason: 'Error' }],
      );
      await processor.stop();
    }, 60_000);
  });

  describe(`flows`, () => {
    test(`[queue-t61] a job of a flow runs after the jobs it depends on, or the driver refuses flows`, async () => {
      const queueName = name('build-bundle');
      const report = { queue: queueName, ref: 'report', data: 'report', dependsOn: ['a', 'b'] };
      const parts = [
        { queue: queueName, ref: 'a', data: 'a' },
        { queue: queueName, ref: 'b', data: 'b' },
      ];
      if (!queue.hasFlows) {
        await assert.rejects(
          queue.addFlow([report, ...parts]),
          testMatch.error({ code: 'leyyo.queue.no-flows' }),
        );
        return;
      }
      await assert.rejects(
        queue.addFlow([
          report,
          ...parts,
          { queue: queueName, ref: 'c', data: 'c', dependsOn: ['a'] },
        ]),
        testMatch.error({ code: 'leyyo.queue.invalid-flow' }),
      );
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
      testMatch.same(Object.keys(ids).sort(), ['a', 'b', 'report']);
      await testTool.until(() => order.length === 3, { timeoutMs: waitMs * 2, intervalMs: 25 });
      assert.equal(order[2], 'report');
      await settled(queueName, ids['report'] ?? '', 'completed');
      await processor.stop();
    }, 60_000);
  });

  describe(`flows whose dependency failed`, () => {
    test(`[queue-t275] a job of a flow whose dependency failed for good never runs`, async () => {
      const queueName = name('ship-bundle');
      if (!queue.hasFlows) {
        return;
      }
      const runs: string[] = [];
      const processor = await queue.process<string>({
        queue: queueName,
        handler: (job) => {
          runs.push(job.data);
          return job.data === 'part' ? Promise.reject(new Error('broken')) : Promise.resolve();
        },
      });
      const ids = await queue.addFlow([
        { queue: queueName, ref: 'ship', data: 'ship', dependsOn: ['part'] },
        { queue: queueName, ref: 'part', data: 'part', retries: 0 },
      ]);
      await testTool.until(() => runs.includes('part'), { timeoutMs: waitMs, intervalMs: 25 });
      await settled(queueName, ids['part'] ?? '', 'failed');
      // Longer than a flow check of the slowest driver (pg-boss, 5 seconds by default).
      await pause(6_000);
      testMatch.same(runs, ['part']);
      await processor.stop();
    }, 60_000);
  });

  describe(`debounce`, () => {
    test(`[queue-t62] adds of a debounced key run once, after the last add, with its data, or the driver refuses debounce`, async () => {
      const queueName = name('reindex-product');
      if (!queue.hasDebounce) {
        await assert.rejects(
          queue.add(queueName, { data: 1, key: 'product-1', debounceMs: 1000 }),
          testMatch.error({ code: 'leyyo.queue.no-debounce' }),
        );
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
        assert.equal((await queue.findJob(queueName, ids[2] ?? ''))?.state, 'delayed');
      }
      await testTool.until(() => runs.length === 1, { timeoutMs: waitMs, intervalMs: 25 });
      await pause(2500);
      testMatch.same(
        runs.map((r) => r.data),
        [3],
      );
      assert.equal(runs[0]?.id, ids[2]);
      assert.ok((runs[0]?.at ?? 0) - lastAt >= 1400);
      await settled(queueName, ids[2] ?? '', 'completed');
      await processor.stop();
    }, 60_000);

    test(`[queue-t63] an add while the debounced job runs starts a new job`, async () => {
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
      await testTool.until(() => runs.length === 1, { timeoutMs: waitMs, intervalMs: 25 });
      const during = await queue.add(queueName, { data: 2, key: 'index-1', debounceMs: 500 });
      assert.notEqual(during, first);
      release();
      await testTool.until(() => runs.length === 2, { timeoutMs: waitMs, intervalMs: 25 });
      await pause(1500);
      testMatch.same(runs, [
        { id: first, data: 1 },
        { id: during, data: 2 },
      ]);
      await processor.stop();
    }, 60_000);

    test(`[queue-t64] a debounce needs a key and is no throttle`, async () => {
      const queueName = name('reindex-product');
      const code = (others: string): string =>
        queue.hasDebounce ? others : 'leyyo.queue.no-debounce';
      await assert.rejects(
        queue.add(queueName, { data: 1, debounceMs: 1000 }),
        testMatch.error({ code: code('leyyo.queue.debounce-without-key') }),
      );
      await assert.rejects(
        queue.add(queueName, { data: 1, key: 'product-2', debounceMs: 1000, throttleMs: 1000 }),
        testMatch.error({ code: code('leyyo.queue.debounce-with-throttle') }),
      );
    });
  });

  // Last: it closes the connection of the suite (and opens it again).
  describe(`from a handler`, () => {
    test(`[queue-t65] a job's handler stops its own worker without waiting for itself`, async () => {
      const queueName = name('stop-inside');
      const finished: boolean[] = [];
      const started = Date.now();
      const processor = await queue.process<number>({
        queue: queueName,
        handler: async (job) => {
          await processor.stop();
          finished.push(!job.signal.aborted);
        },
      });
      await queue.add(queueName, { data: 1 });
      await testTool.until(() => finished.length > 0, { timeoutMs: waitMs, intervalMs: 25 });
      assert.equal(finished[0], true);
      assert.ok(Date.now() - started < waitMs);
    });

    test(`[queue-t66] a job's handler closes its own connection without waiting for itself`, async () => {
      const queueName = name('close-inside');
      const finished: boolean[] = [];
      await queue.process<number>({
        queue: queueName,
        handler: async (job) => {
          if (finished.length === 0) {
            await queue.close();
            finished.push(!job.signal.aborted);
          }
        },
      });
      await queue.add(queueName, { data: 1 });
      await testTool.until(() => finished.length > 0, { timeoutMs: waitMs, intervalMs: 25 });
      assert.equal(finished[0], true);
      assert.equal(queue.isConnected, false);
      await queue.connect();
    });
  });
}
