import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/queue-bullmq', () => import('@leyyo/queue-bullmq'));
