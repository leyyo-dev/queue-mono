import { afterEach, describe, expect, it } from 'vitest';
import { DeveloperError, stereotypes } from '@leyyo/core';
import { cache } from '@leyyo/cache';
import { queues } from '@leyyo/queue';
import { BullMqQueue } from '@leyyo/queue-bullmq';
import { MemoryCache } from '@leyyo/cache/testing';

afterEach(() => {
  queues.$testReset();
  cache.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting', () => {
    const bull = BullMqQueue.create('early').attach();
    expect(bull.isConnected).toBe(false);
    expect(bull.hasProgress).toBe(true);
    expect(() => bull.native).toThrow(DeveloperError);
    expect(stereotypes.of(bull)?.sub).toBe('bullmq');
  });

  it('[3.1.2] connecting without a cache connection of the name is a developer error', async () => {
    const error = await BullMqQueue.create('none')
      .redis('missing')
      .attach()
      .connect()
      .catch((e: unknown) => e);
    expect((error as DeveloperError).code).toBe('leyyo.cache.not-found');
  });

  it('[3.1.3] a cache connection that is not ioredis is refused', async () => {
    MemoryCache.create('mem').attach();
    const error = await BullMqQueue.create('other')
      .redis('mem')
      .attach()
      .connect()
      .catch((e: unknown) => e);
    expect((error as DeveloperError).code).toBe('leyyo.queue.bullmq.not-ioredis');
  });
});
