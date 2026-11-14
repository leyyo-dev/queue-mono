import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/queue-aws', () => import('@leyyo/queue-aws'));
