import { once } from 'node:events';
import { createServer, type ServerResponse } from 'node:http';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { provider } from '@leyyo/core';
import { FetchProvider } from '@leyyo/http-fetch';
import { QueueUnavailableError, queues } from '@leyyo/queue';
import { QueueQstash } from '@leyyo/queue-qstash';

afterEach(() => {
  queues.$testReset();
  provider.$testClear('http-client');
});

test('[queue-t309] QStash shutdown aborts an unanswered opening request', async () => {
  const { queue, started, stop } = await endpoint('open');
  const opening = queue.connect().catch((e: unknown) => e);
  try {
    const response = await started;
    await queue.close(80);
    await vi.waitFor(
      () => {
        assert.equal(response.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await opening) instanceof QueueUnavailableError);
    assert.equal(queue.isConnected, false);
  } finally {
    await stop();
  }
});

test('[queue-t310] QStash shutdown aborts the pending publish and does not send the batch tail', async () => {
  const { queue, started, stop, paths } = await endpoint('publish');
  try {
    await queue.connect();
    const adding = queue
      .addMany('orders.created', [{ data: 1 }, { data: 2 }, { data: 3 }])
      .catch((e: unknown) => e);
    const response = await started;
    await queue.close(80);
    await vi.waitFor(
      () => {
        assert.equal(response.destroyed, true);
      },
      { timeout: 500 },
    );
    const error = await adding;
    assert.ok(error instanceof QueueUnavailableError);
    assert.deepEqual(error.params['ids'], ['published']);
    assert.equal(paths.filter((path) => path.startsWith('/v2/publish/')).length, 2);
  } finally {
    await stop();
  }
});

async function endpoint(mode: 'open' | 'publish'): Promise<{
  queue: QueueQstash;
  started: Promise<ServerResponse>;
  stop: () => Promise<void>;
  paths: string[];
}> {
  const started = Promise.withResolvers<ServerResponse>();
  const paths: string[] = [];
  let publishes = 0;
  FetchProvider.create().client({ timeoutMs: 2000 }).attach();
  const server = createServer((request, response) => {
    const path = request.url ?? '';
    paths.push(path);
    request.resume();
    if (mode === 'open' || (path.startsWith('/v2/publish/') && ++publishes > 1)) {
      response.writeHead(200, { 'content-type': 'application/json' });
      response.write('{');
      started.resolve(response);
      return;
    }
    response.writeHead(200, { 'content-type': 'application/json' });
    response.end(JSON.stringify(path === '/v2/queues' ? [] : { messageId: 'published' }));
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const queue = QueueQstash.create()
    .configure({
      token: 'local',
      currentSigningKey: 'local',
      baseUrl: `http://127.0.0.1:${String(address.port)}`,
      deliveryUrl: 'http://127.0.0.1:1',
      callTimeoutMs: 0,
    })
    .attach();
  return {
    queue,
    started: started.promise,
    paths,
    async stop() {
      server.closeAllConnections();
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}
