import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/queue-pgboss', () => import('@leyyo/queue-pgboss'));
