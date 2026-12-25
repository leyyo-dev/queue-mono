import { afterAll, afterEach, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { createHash, createHmac } from 'node:crypto';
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

  test('[queue-t360] a delivery without a worker asks for a minute or more before the next try, never less than the wait of the job', async () => {
    const queue = QueueQstash.create('idle')
      .configure({ token: 't', currentSigningKey: KEY, deliveryUrl: base })
      .attach();
    const inner = queue as unknown as {
      work: (o: unknown) => Promise<{ stop: () => Promise<void> }>;
      _headersOf: (job: unknown) => Record<string, string>;
    };
    const worker = await inner.work({
      queue: 'emails.send-later',
      concurrency: 1,
      onJob: () => Promise.resolve({ isOk: true }),
    });
    // A pause of the hub stops the worker; the route stays.
    await worker.stop();
    const url = `${base}/leyyo/queue/qstash/emails.send-later`;
    const body = '{}';
    const part = (value: object): string =>
      Buffer.from(JSON.stringify(value)).toString('base64url');
    const signed = `${part({ alg: 'HS256', typ: 'JWT' })}.${part({
      iss: 'Upstash',
      sub: url,
      exp: 9e9,
      nbf: 0,
      body: createHash('sha256').update(body).digest('base64url'),
    })}`;
    const signature = `${signed}.${createHmac('sha256', KEY).update(signed).digest('base64url')}`;
    const waitOf = async (job: object, retried: string): Promise<[number, string | null]> => {
      const forwarded = Object.entries(
        inner._headersOf({ retries: 3, delayMs: 0, headers: {}, ...job }),
      )
        .filter(([name]) => name.startsWith('Upstash-Forward-'))
        .map(([name, value]) => [name.slice('Upstash-Forward-'.length), value]);
      const answer = await fetch(url, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'Upstash-Signature': signature,
          'Upstash-Retried': retried,
          ...(Object.fromEntries(forwarded) as Record<string, string>),
        },
        body,
      });
      return [answer.status, answer.headers.get('retry-after')];
    };
    assert.deepEqual(await waitOf({ retryDelayMs: 1000, isBackoff: false }, '0'), [503, '60']);
    assert.deepEqual(await waitOf({ retryDelayMs: 600_000, isBackoff: false }, '2'), [503, '600']);
    assert.deepEqual(await waitOf({ retryDelayMs: 60_000, isBackoff: true }, '2'), [503, '240']);
  });
});
