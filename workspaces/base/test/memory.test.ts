import { queueSuite, MemoryQueue } from '@leyyo/queue/testing';

queueSuite(2, async (prefix) => {
  const queue = MemoryQueue.create(prefix).attach();
  await queue.connect();
  return { queue };
});
