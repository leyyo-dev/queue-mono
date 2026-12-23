import { afterAll, beforeAll, describe } from 'vitest';
import { config, provider } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { FetchProvider } from '@leyyo/http-fetch';
import { queueSuite } from '@leyyo/queue-testing';
import { QueueQstash } from '@leyyo/queue-qstash';
import { httpServer } from '@leyyo/server';
import { NodeHttpProvider } from '@leyyo/server-node';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against QStash when QUEUE_QSTASH_BASE_URL is set (the local server of
// `npx @upstash/qstash-cli dev`, with its token and signing keys); skipped otherwise. QStash
// delivers to a server of this process on localhost.
const env = testTool.envOf('QUEUE_QSTASH');
const baseUrl = env['baseUrl'];

describe.skipIf(baseUrl === undefined)('qstash', () => {
  vitestKit.useRealRun({
    package: '@leyyo/queue-qstash',
    target: 'QStash development server (npx @upstash/qstash-cli dev)',
    kind: 'emulator',
  });
  let deliveryUrl = '';

  beforeAll(async () => {
    config.load({ sources: [testTool.source({})] });
    FetchProvider.create().client({ timeoutMs: 10_000 }).attach();
    const server = NodeHttpProvider.create().http({ port: 0, host: '127.0.0.1' }).attach();
    const address = await server.listen();
    // QStash's local server delivers to `localhost`, not to `127.0.0.1`.
    deliveryUrl = `http://localhost:${String(address.port)}`;
  });

  afterAll(async () => {
    await httpServer.close();
    httpServer.$testReset();
    provider.$testClear('http-server');
    provider.$testClear('http-client');
    config.$testReset();
  });

  queueSuite(
    3,
    async (prefix) => {
      const queue = QueueQstash.create(prefix)
        .configure({
          token: env['token'] ?? '',
          currentSigningKey: env['currentSigningKey'] ?? '',
          nextSigningKey: env['nextSigningKey'] ?? '',
          deliveryUrl,
          baseUrl: baseUrl ?? '',
        })
        .attach();
      await queue.connect();
      return { queue };
    },
    30_000,
  );
});
