import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  logger,
  messagingCommandTool,
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type MessagingPolicy,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues, type QueueHook, type SourceClosed, type SourceOpened } from '@leyyo/queue';
import { QueueSetup } from '@leyyo/queue';
import { QueueMemory, type QueueMemoryOptions } from '@leyyo/queue/testing';

/** A memory queue that says it shares the cache connection `jobs`, as a driver built on one does. */
class SharingQueue extends QueueMemory {
  static override create(name?: string): QueueSetup<SharingQueue, QueueMemoryOptions> {
    return new QueueSetup<SharingQueue, QueueMemoryOptions>(
      name,
      (settings, n) => new SharingQueue(n, settings),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    this.markShared('cache', 'jobs');
    return super.open();
  }
}

afterEach(() => {
  queues.$testReset();
  sourceHooks.$testReset();
});

describe('hooks', () => {
  test('[queue-t85] a hook object and a transport get opened and closed', async () => {
    const opened: SourceOpened[] = [];
    const closed: SourceClosed[] = [];
    const transport = testTool.transport();
    queues.hook({ opened: (e) => void opened.push(e), closed: (e) => void closed.push(e) });
    queues.hook(transport);
    const item = QueueMemory.create('reports').configure({}).attach();
    await item.connect();
    await item.connect();
    await testTool.settle();
    assert.equal(opened.length, 1);
    testMatch.like(opened[0], {
      area: 'queue',
      tech: 'memory',
      name: 'reports',
      given: 'options',
      omitted: [],
      hasNative: false,
    });
    assert.match(opened[0]?.driver ?? '', /QueueMemory$/);
    assert.equal(opened[0]?.sharedWith, undefined);
    assert.ok(!Number.isNaN(Date.parse(opened[0]?.openedAt ?? '')));
    await item.close();
    await item.close();
    await testTool.settle();
    assert.equal(closed.length, 1);
    testMatch.like(closed[0], { area: 'queue', tech: 'memory', name: 'reports' });
    assert.ok((closed[0]?.openMs ?? NaN) >= 0);
    testMatch.same(
      transport.sent.map((i) => i.channel),
      ['queue.opened', 'queue.closed'],
    );
    testMatch.same(transport.sent[0]?.data, opened[0]);
  });

  test('[queue-t86] without a hook nothing is built', async () => {
    const item = QueueMemory.create().configure({}).attach();
    let read = 0;
    // Only building an event reads the driver's class.
    Object.defineProperty(item, 'constructor', {
      get: () => {
        read += 1;
        return QueueMemory;
      },
    });
    await item.connect();
    await item.close();
    await testTool.settle();
    assert.equal(read, 0);
  });

  test('[queue-t273] a hook that throws or never answers neither delays nor fails the connection', async () => {
    let told = 0;
    queues.hook({
      opened: () => {
        told++;
        throw new Error('a broken hook');
      },
      closed: () => {
        told++;
        throw new Error('a broken hook');
      },
    });
    queues.hook({
      opened: () => new Promise<void>(() => undefined),
      closed: () => new Promise<void>(() => undefined),
    });
    const item = QueueMemory.create('hooked').configure({}).attach();
    await item.connect();
    assert.equal(item.isConnected, true);
    const id = await item.add('reports.build-report', { data: 1 });
    testMatch.like(await item.findJob('reports.build-report', id), { state: 'waiting' });
    await item.close();
    assert.equal(item.isConnected, false);
    await testTool.settle();
    assert.equal(told, 2);
  });

  test('[queue-t87] a driver that shares a connection names it in opened', async () => {
    const opened: SourceOpened[] = [];
    queues.hook({ opened: (e) => void opened.push(e) });
    const queue = SharingQueue.create().configure({}).attach();
    await queue.connect();
    await testTool.settle();
    testMatch.same(opened[0]?.sharedWith, { area: 'cache', name: 'jobs' });
    await queue.close();
  });

  test('[queue-t88] the own hooks of a driver that shares a connection get its name', async () => {
    const opened: SourceOpened[] = [];
    const queue = SharingQueue.create('jobs')
      .configure({})
      .hook({ opened: (e) => void opened.push(e) })
      .attach();
    await queue.connect();
    await testTool.settle();
    testMatch.same(
      opened.map((e) => e.sharedWith),
      [{ area: 'cache', name: 'jobs' }],
    );
    await queue.close();
  });
});

describe('endpoints', () => {
  test('[queue-t89] a worker is declared when it starts and observed at its first job; a producer at its first add', async () => {
    messagingHookTool.$testReset();
    const declared: object[] = [];
    const observed: object[] = [];
    const hook: QueueHook = {
      endpointDeclared: (e) => void declared.push(e),
      endpointObserved: (e) => void observed.push(e),
    };
    queues.hook(hook);
    const item = QueueMemory.create('endpoints').configure({}).attach();
    await item.connect();
    let ran!: () => void;
    const done = new Promise<void>((resolve) => {
      ran = resolve;
    });
    const processor = await item.process({
      queue: 'emails.send-welcome',
      reason: 'welcomes every new user',
      handler: () => {
        ran();
        return Promise.resolve();
      },
    });
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await item.add('emails.send-welcome', { data: { id: 2 } });
    await done;
    await testTool.settle();
    testMatch.like(declared, [
      {
        area: 'queue',
        tech: 'memory',
        source: 'endpoints',
        role: 'reader',
        target: 'emails.send-welcome',
        reason: 'welcomes every new user',
        kind: 'declared',
      },
    ]);
    testMatch.same(observed.map((e) => (e as { role: string }).role).sort(), ['reader', 'writer']);
    testMatch.like(
      observed,
      testMatch.someOf([
        {
          role: 'writer',
          target: 'emails.send-welcome',
          kind: 'observed',
        },
      ]),
    );
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  test('[queue-t90] a queue given by its policy: workers and declared producers outside it are refused, the endpoints carry it', async () => {
    messagingHookTool.$testReset();
    const declared: object[] = [];
    queues.hook({ endpointDeclared: (e) => void declared.push(e) });
    const self = systemInfo.serviceName ?? 'unknown';
    const closed: MessagingPolicy = {
      target: 'emails.send-welcome',
      owner: 'mail-service',
      access: { readers: ['mail-service'], writers: [] },
    };
    const mine: MessagingPolicy = {
      target: 'reports.build-daily',
      owner: self,
      category: 'report',
    };
    const item = QueueMemory.create('policies').configure({}).attach();
    await item.connect();
    assert.equal(
      await testTool.rejectionCodeOf(() =>
        item.process({ queue: closed, handler: () => Promise.resolve() }),
      ),
      'leyyo.core.messaging.not-allowed',
    );
    assert.equal(
      await testTool.rejectionCodeOf(() => {
        item.declare(closed);
        return Promise.resolve();
      }),
      'leyyo.core.messaging.not-allowed',
    );
    item.declare(mine);
    const processor = await item.process({ queue: mine, handler: () => Promise.resolve() });
    assert.equal(processor.queue, 'reports.build-daily');
    const id = await item.add(closed, { data: { id: 1 } });
    assert.equal((await item.findJob(closed, id))?.queue, 'emails.send-welcome');
    await testTool.settle();
    testMatch.like(declared, [
      { role: 'writer', target: 'reports.build-daily', policy: mine },
      { role: 'reader', target: 'reports.build-daily', policy: mine },
    ]);
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
    messagingPolicyTool.$testReset();
  });

  test('[queue-t91] a command of the hub pauses a worker and a resume starts it again', async () => {
    messagingHookTool.$testReset();
    messagingCommandTool.$testReset();
    const changes: string[] = [];
    queues.hook({
      endpointPaused: (e) => void changes.push(`paused ${e.target} ${e.change?.reason ?? ''}`),
      endpointResumed: (e) => void changes.push(`resumed ${e.target} ${e.change?.by ?? ''}`),
    });
    const item = QueueMemory.create('pausing').configure({}).attach();
    await item.connect();
    const got: number[] = [];
    let ran!: () => void;
    const done = new Promise<void>((resolve) => {
      ran = resolve;
    });
    const processor = await item.process({
      queue: 'emails.send-welcome',
      handler: (job) => {
        got.push((job.data as { id: number }).id);
        ran();
        return Promise.resolve();
      },
    });
    await item.$leyyo.pauseReaders({ target: 'emails.send-welcome', reason: 'smtp is down' });
    await item.$leyyo.pauseReaders({ target: 'emails.send-welcome' });
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await testTool.settle();
    testMatch.same(got, []);
    await item.$leyyo.resumeReaders({ source: 'another-queue' });
    await testTool.settle();
    testMatch.same(got, []);
    await item.$leyyo.resumeReaders({ source: 'pausing', by: 'ops' });
    await done;
    testMatch.same(got, [1]);
    await testTool.settle();
    testMatch.same(changes, [
      'paused emails.send-welcome smtp is down',
      'resumed emails.send-welcome ops',
    ]);
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  test('[queue-t92] a resume whose worker cannot start keeps it paused, and a later resume starts it', async () => {
    messagingHookTool.$testReset();
    messagingCommandTool.$testReset();
    const item = QueueMemory.create('failing-resume').configure({}).attach();
    await item.connect();
    const got: number[] = [];
    const processor = await item.process({
      queue: 'emails.send-welcome',
      handler: (job) => {
        got.push((job.data as { id: number }).id);
        return Promise.resolve();
      },
    });
    await item.$leyyo.pauseReaders({ target: 'emails.send-welcome' });
    // The worker cannot start once: the driver refuses it.
    const inner = item as unknown as { work: (options: unknown) => Promise<unknown> };
    const work = inner.work.bind(item);
    inner.work = () => Promise.reject(new Error('down'));
    // Logged, not thrown: the other workers would still resume.
    await item.$leyyo.resumeReaders({ target: 'emails.send-welcome' });
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await testTool.settle(20);
    testMatch.same(got, []);
    inner.work = work;
    await item.$leyyo.resumeReaders({ target: 'emails.send-welcome' });
    await vi.waitFor(
      () => {
        testMatch.same(got, [1]);
      },
      { timeout: 2000 },
    );
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  test('[queue-t93] a pause while a worker starts leaves it stopped; a resume starts it', async () => {
    messagingHookTool.$testReset();
    messagingCommandTool.$testReset();
    const item = QueueMemory.create('pause-while-start').configure({}).attach();
    await item.connect();
    const inner = item as unknown as { work: (options: unknown) => Promise<unknown> };
    const work = inner.work.bind(item);
    let open: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      open = resolve;
    });
    inner.work = async (options) => {
      await gate;
      return work(options);
    };
    const got: number[] = [];
    const starting = item.process({
      queue: 'emails.send-welcome',
      handler: (job) => {
        got.push((job.data as { id: number }).id);
        return Promise.resolve();
      },
    });
    await testTool.settle(5);
    await item.$leyyo.pauseReaders({ target: 'emails.send-welcome' });
    open();
    const processor = await starting;
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await testTool.settle(20);
    testMatch.same(got, []);
    await item.$leyyo.resumeReaders({ target: 'emails.send-welcome' });
    await vi.waitFor(
      () => {
        testMatch.same(got, [1]);
      },
      { timeout: 2000 },
    );
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  test('[queue-t94] a resume whose worker cannot start still resumes the other workers', async () => {
    messagingHookTool.$testReset();
    messagingCommandTool.$testReset();
    const item = QueueMemory.create('resume-others').configure({}).attach();
    await item.connect();
    const got: string[] = [];
    const first = await item.process({
      queue: 'emails.send-welcome',
      handler: () => {
        got.push('welcome');
        return Promise.resolve();
      },
    });
    const second = await item.process({
      queue: 'emails.send-reminder',
      handler: () => {
        got.push('reminder');
        return Promise.resolve();
      },
    });
    await item.$leyyo.pauseReaders({ source: 'resume-others' });
    const inner = item as unknown as { work: (options: { queue: string }) => Promise<unknown> };
    const work = inner.work.bind(item);
    inner.work = (options) =>
      options.queue === 'emails.send-welcome' ? Promise.reject(new Error('down')) : work(options);
    await item.$leyyo.resumeReaders({ source: 'resume-others' });
    await item.add('emails.send-welcome', { data: 1 });
    await item.add('emails.send-reminder', { data: 2 });
    await vi.waitFor(
      () => {
        testMatch.same(got, ['reminder']);
      },
      { timeout: 2000 },
    );
    await first.stop();
    await second.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  test('[queue-t95] a resume whose worker cannot start is tried again in the background until it runs', async () => {
    messagingHookTool.$testReset();
    messagingCommandTool.$testReset();
    const item = QueueMemory.create('resume-retry').configure({}).attach();
    await item.connect();
    const got: number[] = [];
    const processor = await item.process({
      queue: 'emails.send-welcome',
      handler: (job) => {
        got.push((job.data as { id: number }).id);
        return Promise.resolve();
      },
    });
    await item.$leyyo.pauseReaders({ target: 'emails.send-welcome' });
    // The worker cannot start twice: the resume and the first try in the background fail.
    let failures = 2;
    const inner = item as unknown as { work: (options: unknown) => Promise<unknown> };
    const work = inner.work.bind(item);
    inner.work = (options) => {
      if (failures > 0) {
        failures--;
        return Promise.reject(new Error('down'));
      }
      return work(options);
    };
    const lines = logger.$testCapture();
    vi.useFakeTimers();
    try {
      await item.$leyyo.resumeReaders({ target: 'emails.send-welcome' });
      assert.equal(failures, 1);
      // No other resume comes: the waits of the tries (about 1 s, then 2 s) start it.
      await vi.advanceTimersByTimeAsync(5_000);
      assert.equal(failures, 0);
      assert.equal(
        lines.filter((l) => l.message === 'a paused worker could not start again; trying later')
          .length,
        2,
      );
    } finally {
      vi.useRealTimers();
      logger.$testReset();
    }
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await vi.waitFor(
      () => {
        testMatch.same(got, [1]);
      },
      { timeout: 2000 },
    );
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });
});
