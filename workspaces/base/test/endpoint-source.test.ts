import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  HookSet,
  hub,
  logger,
  messagingHookTool,
  sourceHooks,
  type MessagingEndpoint,
  type MessagingHook,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { MemoryHub } from '@leyyo/common-testing';
import { queues, type QueueBase } from '@leyyo/queue';
import { QueueMemory } from '@leyyo/queue/testing';

const EARLY = 'leyyo.core.hub.endpoints.early';

/** A connected memory queue connection, attached to the pool. */
async function openMemory(name: string): Promise<QueueMemory> {
  const item = QueueMemory.create(name).configure({}).attach();
  await item.connect();
  return item;
}

/** Counts how often the endpoints of a connection are read again. */
function countReads(item: QueueBase): { count: number } {
  const reads = { count: 0 };
  const view = item.$leyyo as { endpoints: QueueBase['$leyyo']['endpoints'] };
  const read = view.endpoints;
  view.endpoints = () => {
    reads.count += 1;
    return read();
  };
  return reads;
}

/** What a hook was told as declared: `role target`, sorted. */
function told(events: readonly MessagingEndpoint[]): string[] {
  return events.map((e) => `${e.role} ${e.target}`).sort();
}

afterEach(async () => {
  await hub.stop();
  hub.$testReset();
  queues.$testReset();
  sourceHooks.$testReset();
  messagingHookTool.$testReset();
  logger.$testReset();
});

describe('endpoints read again for a late hook (leyyo/common-mono docs/hooks.md, section 7.1)', () => {
  test('[queue-t346] a hook attached after the workers started and the producers were declared learns them from the connections, with no warning of lost endpoints', async () => {
    const lines = logger.$testCapture();
    const item = await openMemory('late');
    const processor = await item.process({
      queue: 'emails.send-welcome',
      reason: 'welcomes every new user',
      handler: () => Promise.resolve(),
    });
    item.declare('reports.build-daily');
    const reads = countReads(item);
    const declared: MessagingEndpoint[] = [];
    queues.hook({ endpointDeclared: (e) => void declared.push(e) });
    await testTool.settle();
    assert.equal(reads.count, 1);
    testMatch.same(told(declared), ['reader emails.send-welcome', 'writer reports.build-daily']);
    testMatch.like(
      declared.find((e) => e.role === 'reader'),
      {
        area: 'queue',
        tech: 'memory',
        source: 'late',
        reason: 'welcomes every new user',
        kind: 'declared',
      },
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    // Read once: a second hook takes what is declared from then on.
    queues.hook({});
    await testTool.settle();
    assert.equal(reads.count, 1);
    await processor.stop();
    await item.close();
  });

  test('[queue-t347] with no hook of the area nothing is read again and nothing is told, whatever else is attached', async () => {
    const lines = logger.$testCapture();
    const item = await openMemory('silent');
    let ran!: () => void;
    const done = new Promise<void>((resolve) => {
      ran = resolve;
    });
    const processor = await item.process({
      queue: 'emails.send-welcome',
      handler: () => {
        ran();
        return Promise.resolve();
      },
    });
    item.declare('reports.build-daily');
    await item.add('emails.send-welcome', { data: { id: 1 } });
    await done;
    const reads = countReads(item);
    // A hook of another area raises the attach signal; the queue area still has none.
    new HookSet<MessagingHook>('broker', '@leyyo/queue-test').add({});
    await testTool.settle();
    assert.equal(reads.count, 0);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await processor.stop();
    await item.close();
  });

  test('[queue-t348] only what lives is read again: not a worker that stopped, a producer that only added, or a closed connection', async () => {
    const lines = logger.$testCapture();
    const item = await openMemory('living');
    const closed = await openMemory('closed');
    const stopped = await item.process({
      queue: 'emails.send-welcome',
      handler: () => Promise.resolve(),
    });
    const processor = await item.process({
      queue: 'emails.send-goodbye',
      handler: () => Promise.resolve(),
    });
    await stopped.stop();
    // Added, never declared: it is told as observed with its next job, not as declared.
    await item.add('reports.build-weekly', { data: { id: 1 } });
    item.declare('reports.build-daily');
    closed.declare('reports.build-monthly');
    await closed.close();
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(told(declared), ['reader emails.send-goodbye', 'writer reports.build-daily']);
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await processor.stop();
    await item.close();
  });

  test('[queue-t349] a closed connection gives nothing to a late hook; opened again, the writers it declared before the close are read again when the transport of the hub comes', async () => {
    const lines = logger.$testCapture();
    const item = await openMemory('reopened');
    item.declare('reports.build-daily');
    await item.close();
    testMatch.same(item.$leyyo.endpoints(), []);
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(declared, []);
    // No hook again, as in a process whose hub gets its transport late.
    sourceHooks.$testReset();
    messagingHookTool.$testReset();
    await item.connect();
    const processor = await item.process({
      queue: 'emails.send-welcome',
      handler: () => Promise.resolve(),
    });
    const central = MemoryHub.create();
    hub.use(central.transport());
    await testTool.settle();
    testMatch.same(
      central.sent
        .filter((s) => s.channel === 'queue.endpoint-declared')
        .map((s) => {
          const data = s.data as MessagingEndpoint;
          return `${data.role} ${data.target}`;
        })
        .sort(),
      ['reader emails.send-welcome', 'writer reports.build-daily'],
    );
    testMatch.same(
      lines.filter((l) => l.error?.code === EARLY),
      [],
    );
    await processor.stop();
    await item.close();
  });

  test('[queue-t352] a declared queue stays known to a hook attached later after the connection wrote to more other queues than `maxQueues`', async () => {
    const item = QueueMemory.create('bounded').configure({ maxQueues: 2 }).attach();
    await item.connect();
    item.declare('orders.order-shipped');
    for (const name of ['orders.order-paid', 'orders.order-packed', 'orders.order-sent']) {
      await item.add(name, { data: {} });
    }
    const declared: MessagingEndpoint[] = [];
    sourceHooks.hook({ endpointDeclared: (e: MessagingEndpoint) => void declared.push(e) });
    await testTool.settle();
    testMatch.same(told(declared), ['writer orders.order-shipped']);
    await item.close();
  });
});
