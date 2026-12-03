import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, transportPolicy } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { queues } from '@leyyo/queue';
import { QUEUE_QSTASH_CONFIG, QueueQstash } from '@leyyo/queue-qstash';

const KEY = 'sig_test_current';

afterEach(() => {
  queues.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
});

/** Loads a config of `environment` with `env`. */
function load(environment: string, env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source({ DEPLOY_ENV: environment, ...env })] });
}

describe('transport policy (common-1660)', () => {
  test('[queue-t266] off loopback an http:// delivery address is refused at attach in production; https:// goes', () => {
    load('production');
    assert.equal(
      testTool.codeOf(() =>
        QueueQstash.create()
          .configure({ token: 't', currentSigningKey: KEY, deliveryUrl: 'http://velo.example/api' })
          .attach(),
      ),
      'leyyo.core.transport.refused',
    );
    queues.$testReset();
    QueueQstash.create()
      .configure({ token: 't', currentSigningKey: KEY, deliveryUrl: 'https://velo.example/api' })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });

  test('[queue-t267] an exception with a reason is accepted in production, from the options or QUEUE_QSTASH_INSECURE_REASON', () => {
    load('production', {
      QUEUE_QSTASH_TOKEN: 't',
      QUEUE_QSTASH_CURRENT_SIGNING_KEY: KEY,
      QUEUE_QSTASH_DELIVERY_URL: 'http://velo.example/api',
      QUEUE_QSTASH_INSECURE_REASON: 'TLS ends at the load balancer',
    });
    QueueQstash.create().configure(QUEUE_QSTASH_CONFIG).attach().$leyyo.options();
    QueueQstash.create('orders')
      .configure({
        token: 't',
        currentSigningKey: KEY,
        deliveryUrl: 'http://orders.velo.example',
        insecure: { reason: 'a closed network' },
      })
      .attach();
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'qstash-delivery',
        name: 'main',
        tls: 'none',
        hasCredentials: false,
        reason: 'TLS ends at the load balancer',
      },
      { kind: 'qstash-delivery', name: 'orders', reason: 'a closed network' },
    ]);
    assert.equal(transportPolicy.exceptions().length, 2);
    assert.equal(
      testTool.codeOf(() =>
        QueueQstash.create('blank')
          .configure({
            token: 't',
            currentSigningKey: KEY,
            deliveryUrl: 'http://velo.example',
            insecure: { reason: '' },
          })
          .attach(),
      ),
      'leyyo.core.transport.no-reason',
    );
  });

  test('[queue-t268] on loopback an http:// delivery address goes without an exception, also from the config', () => {
    load('production', {
      QUEUE_QSTASH_TOKEN: 't',
      QUEUE_QSTASH_CURRENT_SIGNING_KEY: KEY,
      QUEUE_QSTASH_DELIVERY_URL: 'http://127.0.0.1:7100',
    });
    QueueQstash.create().configure(QUEUE_QSTASH_CONFIG).attach().$leyyo.options();
    QueueQstash.create('local')
      .configure({ token: 't', currentSigningKey: KEY, deliveryUrl: 'http://localhost:7100' })
      .attach();
    testMatch.same(transportPolicy.exceptions(), []);
  });
});
