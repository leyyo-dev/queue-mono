import { strict as assert } from 'node:assert';
import { vi } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { Redis, type RedisOptions } from '@leyyo/cache-ioredis/sdk';

/** A Redis server or a sentinel. */
export interface Address {
  readonly host: string;
  readonly port: number;
}

/**
 * The Sentinel set of the catalog (`ly-redis-sentinel`: a primary, a replica and three sentinels),
 * which a test fails over by an order or by freezing the primary. Nothing else may use it meanwhile.
 */
export class Sentinels {
  private readonly _env = testTool.envOf('CACHE_IOREDIS');
  private readonly _auth = new URL(this._env['sentinelUrl'] ?? 'redis://127.0.0.1:1');
  private readonly _name = this._env['sentinelName'] ?? 'mymaster';

  /** Whether the environment names the set. */
  readonly isSet = this._env['sentinels'] !== undefined && this._env['sentinelUrl'] !== undefined;

  /** The addresses of the sentinels. */
  readonly addresses: readonly Address[] = (this._env['sentinels'] ?? '').split(',').map((s) => {
    const [host = '', port] = s.split(':');
    return { host, port: Number(port) };
  });

  /** The credentials of the servers in a URL nobody listens on: ioredis does not open it. */
  get url(): string {
    const url = new URL(this._auth);
    url.port = '1';
    return url.href;
  }

  /** The URL of the first sentinel itself. */
  get sentinelUrl(): string {
    const url = new URL(this._auth);
    url.username = '';
    url.port = String(this.addresses[0]?.port);
    return url.href;
  }

  /** The options of ioredis for the set. */
  get native(): RedisOptions {
    return {
      sentinels: [...this.addresses],
      name: this._name,
      sentinelPassword: this._password,
    };
  }

  /** The primary, as the first sentinel names it. */
  async primary(): Promise<Address> {
    return this._primaryOf(this._first);
  }

  /** Until all sentinels name one primary and its replica follows it. */
  async whole(): Promise<void> {
    await vi.waitFor(
      async () => {
        const at = await this.primary();
        for (const sentinel of this.addresses) {
          assert.deepEqual(await this._primaryOf(sentinel), at);
          const [replica] = (await this._ask(sentinel, [
            'sentinel',
            'replicas',
            this._name,
          ])) as string[][];
          assert.equal(replica?.[replica.indexOf('flags') + 1], 'slave');
          assert.match(
            String(await this._ask(sentinel, ['sentinel', 'ckquorum', this._name])),
            /^OK/,
          );
        }
        const info = String(await this._ask(at, ['info', 'replication'], true));
        assert.match(info, /^role:master/m);
        assert.match(info, /state=online/);
      },
      { timeout: 40_000, interval: 200 },
    );
  }

  /** A failover ordered by hand: the old primary stays alive, and writable for some seconds. */
  async order(): Promise<void> {
    await this._ask(this._first, ['sentinel', 'failover', this._name]);
  }

  /** The primary keeps its connections and answers nobody for 8 seconds, the sentinels included. */
  async freeze(): Promise<void> {
    await this._ask(await this.primary(), ['client', 'pause', '8000', 'all'], true);
  }

  private get _first(): Address {
    const [first] = this.addresses;
    assert.ok(first !== undefined);
    return first;
  }

  private get _password(): string {
    return decodeURIComponent(this._auth.password);
  }

  private async _primaryOf(sentinel: Address): Promise<Address> {
    const [host, port] = (await this._ask(sentinel, [
      'sentinel',
      'get-master-addr-by-name',
      this._name,
    ])) as string[];
    return { host: host ?? '', port: Number(port) };
  }

  /** One command on a connection of its own. */
  private async _ask(
    at: Address,
    [name = '', ...args]: readonly string[],
    isServer = false,
  ): Promise<unknown> {
    const one = new Redis({
      ...at,
      ...(isServer ? { username: decodeURIComponent(this._auth.username) } : {}),
      password: this._password,
      lazyConnect: true,
      enableReadyCheck: false,
      disableClientInfo: true,
      protocol: 2,
      commandTimeout: 1000,
      retryStrategy: () => null,
    });
    one.on('error', () => undefined);
    try {
      await one.connect();
      return await one.call(name, ...args);
    } finally {
      one.disconnect();
    }
  }
}
