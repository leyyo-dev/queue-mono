import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/queue-qstash', () => import('@leyyo/queue-qstash'));
