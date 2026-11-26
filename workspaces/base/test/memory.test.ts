import { QueueMemory } from '@leyyo/queue/testing';
import { queueSuite } from '@leyyo/queue/testing/suite';

queueSuite(2, async (prefix) => {
  const queue = QueueMemory.create(prefix).configure({}).attach();
  await queue.connect();
  return { queue };
});
