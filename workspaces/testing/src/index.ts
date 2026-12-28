// The shared tests of the queue packages. They need Vitest, so they live in this test-only
// package (a dev dependency); the fakes that need no Vitest stay in `@leyyo/queue/testing`.
import './leyyo/guard.ts';

export { queueSuite, type QueueSuiteFactory, type QueueSuiteTarget } from './suite.ts';
