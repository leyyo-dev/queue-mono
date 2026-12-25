import { once } from 'node:events';
import { createServer, type AddressInfo, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { PgBoss } from 'pg-boss';
import { QueueUnavailableError, queues } from '@leyyo/queue';
import { QueuePgboss } from '@leyyo/queue-pgboss';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { pg } from '@leyyo/sql-postgres/sdk';

afterEach(() => {
  vi.restoreAllMocks();
  queues.$testReset();
  sqls.$testReset();
});

function stubStart(): void {
  vi.spyOn(PgBoss.prototype, 'start').mockImplementation(function (this: PgBoss) {
    return Promise.resolve(this);
  });
  vi.spyOn(SqlPostgres.prototype, 'connect').mockResolvedValue(undefined);
}

test('[queue-t363] an open its caller aborts ends while the database does not answer', async () => {
  // Takes the connection and never says a word.
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address() as AddressInfo;
  const queue = QueuePgboss.create('silent')
    .configure({ host: '127.0.0.1', port, database: 'app', user: 'user', callTimeoutMs: 5000 })
    .attach();
  const controller = new AbortController();
  const connecting = queue.connect(controller.signal).catch((e: unknown) => e);
  try {
    await vi.waitFor(() => {
      assert.equal(sockets.size, 1);
    });
    controller.abort();
    assert.ok((await connecting) instanceof QueueUnavailableError);
    // The next open is a new one, not a wait for the first.
    const again = new AbortController();
    const next = queue.connect(again.signal).catch((e: unknown) => e);
    await vi.waitFor(() => {
      assert.equal(sockets.size, 2);
    });
    again.abort();
    assert.ok((await next) instanceof QueueUnavailableError);
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    server.close();
  }
});

test('[queue-t304] pg-boss shutdown destroys a socket stalled on LISTEN', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    socket.once('data', () => {
      socket.on('data', (data) => {
        if (data.includes('LISTEN')) {
          request.resolve(socket);
        }
      });
      // AuthenticationOk and ReadyForQuery. Leave the following LISTEN unanswered.
      socket.write(Buffer.from('5200000008000000005a0000000549', 'hex'));
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const options = { host: '127.0.0.1', port: address.port, database: 'app', user: 'user' };
  const pool = new pg.Pool(options);
  stubStart();
  vi.spyOn(PgBoss.prototype, 'stop').mockResolvedValue(undefined);
  vi.spyOn(SqlPostgres.prototype, 'native', 'get').mockReturnValue(pool);
  const closePool = vi.spyOn(SqlPostgres.prototype, 'close').mockResolvedValue(undefined);
  const queue = QueuePgboss.create()
    .configure({ ...options, callTimeoutMs: 0 })
    .attach();
  const connecting = queue.connect().catch((e: unknown) => e);
  try {
    const socket = await request.promise;
    await queue.close(80);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof QueueUnavailableError);
    assert.equal(closePool.mock.calls.length, 1);
    assert.equal(pool.totalCount, 0);
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await pool.end();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

test('[queue-t305] an owned SQL pool begins closing when the pg-boss stop deadline expires', async () => {
  const gate = Promise.withResolvers<undefined>();
  stubStart();
  const stop = vi.spyOn(PgBoss.prototype, 'stop').mockReturnValue(gate.promise);
  const closePool = vi.spyOn(SqlPostgres.prototype, 'close').mockResolvedValue(undefined);
  const queue = QueuePgboss.create()
    .configure({
      host: '127.0.0.1',
      port: 1,
      database: 'app',
      user: 'user',
      isListening: false,
      callTimeoutMs: 0,
    })
    .attach();
  await queue.connect();
  try {
    await queue.close(80);
    assert.equal(stop.mock.calls.length, 1);
    assert.equal(closePool.mock.calls.length, 1);
  } finally {
    gate.resolve(undefined);
  }
});

test('[queue-t306] shutdown cancels a real pg-boss startup query without closing its shared pool', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    socket.once('data', () => {
      socket.once('data', () => {
        request.resolve(socket);
      });
      // AuthenticationOk and ReadyForQuery. Withhold the first pg-boss startup result.
      socket.write(Buffer.from('5200000008000000005a0000000549', 'hex'));
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const options = { host: '127.0.0.1', port: address.port, database: 'app', user: 'user' };
  const pool = new pg.Pool(options);
  const shared = SqlPostgres.create('shared').configure(options).attach();
  vi.spyOn(shared, 'connect').mockResolvedValue(undefined);
  vi.spyOn(shared, 'native', 'get').mockReturnValue(pool);
  const closePool = vi.spyOn(shared, 'close').mockResolvedValue(undefined);
  const queue = QueuePgboss.create()
    .configure({ ...options, callTimeoutMs: 0 })
    .attach();
  const connecting = queue.connect().catch((e: unknown) => e);
  try {
    const socket = await request.promise;
    await queue.close(80);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof QueueUnavailableError);
    assert.equal(closePool.mock.calls.length, 0);
    assert.equal(pool.totalCount, 0);
    const peer = await pool.connect();
    peer.release();
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await pool.end();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});
