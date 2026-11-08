import { afterEach, describe, expect, it } from 'vitest';
import type { HookTransport } from '@leyyo/core';
import { queues, type SourceClosed, type SourceOpened } from '@leyyo/queue';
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
    Object.defineProperty(item, 'tech', {
      get: () => {
        read += 1;
        return 'memory';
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
});
