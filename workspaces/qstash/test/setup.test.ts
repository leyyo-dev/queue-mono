import { afterAll, afterEach, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { createHmac } from 'node:crypto';
import { config, DeveloperError, provider, registry, Sealed } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues } from '@leyyo/queue';
import { QueueQstash, QueueQstashConfig } from '@leyyo/queue-qstash';
import { httpServer } from '@leyyo/server';
import { NodeHttpProvider } from '@leyyo/server-node';

const KEY = 'sig_test_current';

afterEach(() => {
  queues.$testReset();
});

describe('setup without a server', () => {
  test('[queue-t194] nothing works before connecting, and QStash says what it lacks', () => {
    const queue = QueueQstash.create('early')
      .configure({ token: 't', currentSigningKey: KEY, deliveryUrl: 'https://velo.example' })
      .attach();
    assert.equal(queue.isConnected, false);
    testMatch.same(
      [queue.hasProgress, queue.hasPriority, queue.hasJobState, queue.hasUniqueKey],
      [false, false, false, false],
    );
    assert.throws(() => queue.native, DeveloperError);
  });

  test('[queue-t195] the connection fields are sealed (dsr.9.1), the tuning ones are not', () => {
    const sealed = registry.get(Sealed);
    const fields: (keyof QueueQstashConfig)[] = [
      'token',
      'currentSigningKey',
      'nextSigningKey',
      'deliveryUrl',
      'baseUrl',
      'insecure',
      'isBaggageTrusted',
      'retries',
      'retryDelayMs',
      'isBackoff',
    ];
    testMatch.same(
      fields.filter((f) => registry.has(QueueQstashConfig, sealed, f)),
      [
        'token',
        'currentSigningKey',
        'nextSigningKey',
        'deliveryUrl',
        'baseUrl',
        'insecure',
        'isBaggageTrusted',
      ],
    );
  });
});

describe('the delivery route', () => {
  let base = '';

  beforeAll(async () => {
    config.load({ sources: [testTool.source({})] });
    const server = NodeHttpProvider.create().http({ port: 0, host: '127.0.0.1' }).attach();
    const address = await server.listen();
    base = `http://127.0.0.1:${String(address.port)}`;
  });

  afterAll(async () => {
    await httpServer.close();
    httpServer.$testReset();
    provider.$testClear('http-server');
    config.$testReset();
  });

  test('[queue-t196] a delivery without a valid signature is refused with 401 and never runs', async () => {
    const queue = QueueQstash.create('route')
      .configure({ token: 't', currentSigningKey: KEY, deliveryUrl: base })
      .attach();
    let ran = 0;
    // The route is added with the first worker; the worker needs no open connection here.
    const worker = await (
      queue as unknown as { work: (o: unknown) => Promise<{ stop: () => Promise<void> }> }
    ).work({
      queue: 'emails.send-welcome',
      concurrency: 1,
      onJob: () => {
        ran++;
        return Promise.resolve({ isOk: true });
      },
    });
    const head = Buffer.from('{"alg":"HS256","typ":"JWT"}').toString('base64url');
    const payload = Buffer.from(
      JSON.stringify({
        iss: 'Upstash',
        sub: `${base}/leyyo/queue/qstash/emails.send-welcome`,
        exp: 9e9,
      }),
    ).toString('base64url');
    const forged = `${head}.${payload}.${createHmac('sha256', 'sig_other').update(`${head}.${payload}`).digest('base64url')}`;
    for (const headers of [{}, { 'Upstash-Signature': forged }]) {
      const answer = await fetch(`${base}/leyyo/queue/qstash/emails.send-welcome`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...headers },
        body: '{}',
      });
      assert.equal(answer.status, 401);
    }
    assert.equal(ran, 0);
    await worker.stop();
  });
});
