// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { JobStateItems } from './job-state.ts';
import { WorkerStatusItems } from './worker-status.ts';

defineLiteral(JobStateItems, 'leyyo.queue.JobState');
defineLiteral(WorkerStatusItems, 'leyyo.queue.WorkerStatus');
