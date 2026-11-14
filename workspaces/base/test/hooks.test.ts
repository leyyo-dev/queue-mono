import { afterEach, describe, expect, it } from 'vitest';
import {
  DeveloperError,
  messagingCommandTool,
  messagingHookTool,
  messagingPolicyTool,
  sourceHooks,
  systemInfo,
  type HookTransport,
  type MessagingPolicy,
} from '@leyyo/core';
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

/** The code of the developer error a call fails with. */
async function codeOf(call: () => Promise<unknown>): Promise<string | undefined> {
  try {
    await call();
  } catch (e) {
    return e instanceof DeveloperError ? e.code : undefined;
  }
  return undefined;
}

/** Waits until the hooks' calls, which are not awaited, ran. */
const settle = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));

/** A transport that keeps what it is sent. */
function fakeTransport(sent: { channel: string; data: object }[]): HookTransport {
  return {
    send: (channel, data) => {
      sent.push({ channel, data });
      return Promise.resolve();
    },
    request: () => Promise.reject(new Error('no request')),
    consume: () => Promise.resolve(() => Promise.resolve()),
  };
}

afterEach(() => {
  queues.$testReset();
  sourceHooks.$testReset();
});

describe('[10.1] hooks', () => {
  it('[10.1.1] a hook object and a transport get opened and closed', async () => {
    const opened: SourceOpened[] = [];
    const closed: SourceClosed[] = [];
    const sent: { channel: string; data: object }[] = [];
    queues.hook({ opened: (e) => void opened.push(e), closed: (e) => void closed.push(e) });
    queues.hook(fakeTransport(sent));
    const item = QueueMemory.create('reports').configure({}).attach();
    await item.connect();
    await item.connect();
    await settle();
    expect(opened).toHaveLength(1);
    expect(opened[0]).toMatchObject({
      area: 'queue',
      tech: 'memory',
      name: 'reports',
      given: 'options',
      omitted: [],
      hasNative: false,
    });
    expect(opened[0]?.driver).toMatch(/QueueMemory$/);
    expect(opened[0]?.sharedWith).toBeUndefined();
    expect(Date.parse(opened[0]?.openedAt ?? '')).not.toBeNaN();
    await item.close();
    await item.close();
    await settle();
    expect(closed).toHaveLength(1);
    expect(closed[0]).toMatchObject({ area: 'queue', tech: 'memory', name: 'reports' });
    expect(closed[0]?.openMs).toBeGreaterThanOrEqual(0);
    expect(sent.map((i) => i.channel)).toEqual(['queue.opened', 'queue.closed']);
    expect(sent[0]?.data).toEqual(opened[0]);
  });

  it('[10.1.2] without a hook nothing is built', async () => {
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
    await settle();
    expect(read).toBe(0);
  });

  it('[10.1.3] a failing hook fails neither connect nor close', async () => {
    const opened: SourceOpened[] = [];
    queues.hook({
      opened: () => Promise.reject(new Error('down')),
      closed: () => {
        throw new Error('sync');
      },
    });
    queues.hook({ opened: (e) => void opened.push(e) });
    const item = QueueMemory.create().configure({}).attach();
    await expect(item.connect()).resolves.toBeUndefined();
    await expect(item.close()).resolves.toBeUndefined();
    await settle();
    expect(opened).toHaveLength(1);
  });

  it('[10.1.4] a driver that shares a connection names it in opened', async () => {
    const opened: SourceOpened[] = [];
    queues.hook({ opened: (e) => void opened.push(e) });
    const queue = SharingQueue.create().configure({}).attach();
    await queue.connect();
    await settle();
    expect(opened[0]?.sharedWith).toEqual({ area: 'cache', name: 'jobs' });
    await queue.close();
  });

  it('[10.1.5] a connection with hooks of its own sends only to them', async () => {
    const area: string[] = [];
    const own: string[] = [];
    const sent: { channel: string; data: object }[] = [];
    queues.hook({ opened: (e) => void area.push(e.name), closed: (e) => void area.push(e.name) });
    const item = QueueMemory.create('reports')
      .configure({})
      .hook({ opened: (e) => void own.push(`opened ${e.name}`) })
      .hook(fakeTransport(sent))
      .attach();
    await item.connect();
    await item.close();
    await settle();
    expect(own).toEqual(['opened reports']);
    expect(sent.map((i) => i.channel)).toEqual(['queue.opened', 'queue.closed']);
    expect(area).toEqual([]);
  });

  it('[10.1.6] a connection without hooks of its own still sends to the area', async () => {
    const area: string[] = [];
    const own: string[] = [];
    queues.hook({ opened: (e) => void area.push(e.name) });
    const item = QueueMemory.create('reports')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name) })
      .attach();
    const other = QueueMemory.create('other').configure({}).attach();
    await item.connect();
    await other.connect();
    await settle();
    expect(own).toEqual(['reports']);
    expect(area).toEqual(['other']);
  });

  it('[10.1.7] an area hook with override replaces the hooks of a connection', async () => {
    const area: string[] = [];
    const plain: string[] = [];
    const own: string[] = [];
    queues.hook({ opened: (e) => void area.push(e.name) }, { override: true });
    queues.hook({ opened: (e) => void plain.push(e.name) });
    const item = QueueMemory.create('reports')
      .configure({})
      .hook({ opened: (e) => void own.push(e.name) })
      .attach();
    const other = QueueMemory.create('other').configure({}).attach();
    await item.connect();
    await other.connect();
    await settle();
    expect(area).toEqual(['reports', 'other']);
    expect(plain).toEqual(['other']);
    expect(own).toEqual([]);
  });

  it('[10.1.8] a hook of every data source reaches a connection of the area', async () => {
    const opened: string[][] = [];
    const closed: string[][] = [];
    const sent: { channel: string; data: object }[] = [];
    sourceHooks.hook({
      opened: (e) => void opened.push([e.area, e.name]),
      closed: (e) => void closed.push([e.area, e.name]),
    });
    sourceHooks.hook(fakeTransport(sent));
    const item = QueueMemory.create('reports').configure({}).attach();
    await item.connect();
    await item.close();
    await settle();
    expect(opened).toEqual([['queue', 'reports']]);
    expect(closed).toEqual([['queue', 'reports']]);
    expect(sent.map((i) => i.channel)).toEqual(['queue.opened', 'queue.closed']);
  });

  it('[10.1.9] .hook(...) adds on every call and is refused once attached', async () => {
    const first: string[] = [];
    const second: string[] = [];
    const setup = QueueMemory.create('reports')
      .configure({})
      .hook({ opened: (e) => void first.push(e.name) })
      .hook({ opened: (e) => void second.push(e.name) });
    const item = setup.attach();
    expect(() => setup.hook({})).toThrow(expect.objectContaining({ code: 'leyyo.queue.attached' }));
    await item.connect();
    await settle();
    expect(first).toEqual(['reports']);
    expect(second).toEqual(['reports']);
  });

  it('[10.1.10] the own hooks of a driver that shares a connection get its name', async () => {
    const opened: SourceOpened[] = [];
    const queue = SharingQueue.create('jobs')
      .configure({})
      .hook({ opened: (e) => void opened.push(e) })
      .attach();
    await queue.connect();
    await settle();
    expect(opened.map((e) => e.sharedWith)).toEqual([{ area: 'cache', name: 'jobs' }]);
    await queue.close();
  });
});

describe('[10.2] endpoints', () => {
  it('[10.2.1] a worker is declared when it starts and observed at its first job; a producer at its first add', async () => {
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
    await settle();
    expect(declared).toEqual([
      expect.objectContaining({
        area: 'queue',
        tech: 'memory',
        source: 'endpoints',
        role: 'reader',
        target: 'emails.send-welcome',
        reason: 'welcomes every new user',
        kind: 'declared',
      }),
    ]);
    expect(observed.map((e) => (e as { role: string }).role).sort()).toEqual(['reader', 'writer']);
    expect(observed).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          role: 'writer',
          target: 'emails.send-welcome',
          kind: 'observed',
        }),
      ]),
    );
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  it('[10.2.2] a queue given by its policy: workers and declared producers outside it are refused, the endpoints carry it', async () => {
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
    expect(
      await codeOf(() => item.process({ queue: closed, handler: () => Promise.resolve() })),
    ).toBe('leyyo.core.messaging.not-allowed');
    expect(
      await codeOf(() => {
        item.declare(closed);
        return Promise.resolve();
      }),
    ).toBe('leyyo.core.messaging.not-allowed');
    item.declare(mine);
    const processor = await item.process({ queue: mine, handler: () => Promise.resolve() });
    expect(processor.queue).toBe('reports.build-daily');
    const id = await item.add(closed, { data: { id: 1 } });
    expect((await item.getJob(closed, id))?.queue).toBe('emails.send-welcome');
    await settle();
    expect(declared).toEqual([
      expect.objectContaining({ role: 'writer', target: 'reports.build-daily', policy: mine }),
      expect.objectContaining({ role: 'reader', target: 'reports.build-daily', policy: mine }),
    ]);
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
    messagingPolicyTool.$testReset();
  });

  it('[10.2.4] a command of the hub pauses a worker and a resume starts it again', async () => {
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
    await settle();
    expect(got).toEqual([]);
    await item.$leyyo.resumeReaders({ source: 'another-queue' });
    await settle();
    expect(got).toEqual([]);
    await item.$leyyo.resumeReaders({ source: 'pausing', by: 'ops' });
    await done;
    expect(got).toEqual([1]);
    await settle();
    expect(changes).toEqual([
      'paused emails.send-welcome smtp is down',
      'resumed emails.send-welcome ops',
    ]);
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });

  it('[10.2.5] a resume whose worker cannot start keeps it paused, and a later resume starts it', async () => {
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
    await expect(item.$leyyo.resumeReaders({ target: 'emails.send-welcome' })).rejects.toThrow();
    inner.work = work;
    await item.$leyyo.resumeReaders({ target: 'emails.send-welcome' });
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await expect.poll(() => got, { timeout: 2000 }).toEqual([1]);
    await processor.stop();
    await item.close();
    messagingHookTool.$testReset();
  });
});
