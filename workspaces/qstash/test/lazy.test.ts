import { afterAll, afterEach, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { config, connections, provider, testResets } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { FetchProvider } from '@leyyo/http-fetch';
import { QueueHost, queues, workers } from '@leyyo/queue';
import { QUEUE_QSTASH_CONFIG, QueueQstash } from '@leyyo/queue-qstash';

/** The calls the stand-in of QStash got, as `METHOD path`. */
const calls: string[] = [];
let server: Server;
let baseUrl = '';

beforeAll(async () => {
  // A stand-in of QStash's API: the list of queues answers the open, a publish gets an id.
  server = createServer((request, response) => {
    calls.push(`${request.method ?? ''} ${request.url ?? ''}`);
    request.resume();
    request.on('end', () => {
      response.setHeader('content-type', 'application/json');
      response.end(request.method === 'POST' ? '{"messageId":"msg-1"}' : '[]');
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  baseUrl = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}`;
});

afterAll(async () => {
  await new Promise<void>((resolve) =>
    server.close(() => {
      resolve();
    }),
  );
});

afterEach(async () => {
  calls.length = 0;
  await workers.stop();
  connections.$testReset();
  workers.$testReset();
  queues.$testReset();
  provider.$testClear('http-client');
  config.$testReset();
  await testResets.$testRun();
});

/** The keys of a QStash connection on the stand-in, with `extra` on top. */
function sourceOf(extra: Record<string, string> = {}): ReturnType<typeof testTool.source> {
  return testTool.source({
    QUEUE_QSTASH_TOKEN: 'token',
    QUEUE_QSTASH_CURRENT_SIGNING_KEY: 'sig_test_current',
    QUEUE_QSTASH_DELIVERY_URL: 'https://velo.example/orders-api',
    QUEUE_QSTASH_BASE_URL: baseUrl,
    ...extra,
  });
}

describe('a QStash connection opened on its first use', () => {
  test('[queue-t230] it stays closed at start and opens on its first add; QUEUE_QSTASH_EAGER opens it at start, QUEUE_QSTASH_LISTENERS is read', async () => {
    config.load({ sources: [sourceOf()] });
    FetchProvider.create().client({ timeoutMs: 5_000 }).attach();
    const lazy = QueueQstash.create().configure(QUEUE_QSTASH_CONFIG).attach();
    assert.equal(lazy.$leyyo.isEager(), false);
    const host = new QueueHost();
    await host.connect();
    await host.serve();
    try {
      assert.equal(lazy.isConnected, false);
      assert.equal(connections.find('queue', 'main')?.isIdle, true);
      testMatch.same(calls, []);
      await lazy.add('emails.send-welcome', { data: 1 });
      assert.equal(lazy.isConnected, true);
      testMatch.same(calls, [
        'GET /v2/queues',
        `POST /v2/publish/https://velo.example/orders-api/leyyo/queue/qstash/emails.send-welcome`,
      ]);
    } finally {
      await host.close();
    }
    calls.length = 0;
    queues.$testReset();
    connections.$testReset();
    config.$testReset();
    config.load({
      sources: [sourceOf({ QUEUE_QSTASH_EAGER: 'true', QUEUE_QSTASH_LISTENERS: 'off' })],
    });
    const eager = QueueQstash.create().configure(QUEUE_QSTASH_CONFIG).attach();
    assert.equal(eager.$leyyo.isEager(), true);
    assert.equal(eager.$leyyo.isListening(), false);
    const eagerHost = new QueueHost();
    await eagerHost.connect();
    await eagerHost.serve();
    try {
      // Opened at start, without an add: QStash was asked for its queues.
      assert.equal(eager.isConnected, true);
      testMatch.same(calls, ['GET /v2/queues']);
    } finally {
      await eagerHost.close();
    }
  });
});
