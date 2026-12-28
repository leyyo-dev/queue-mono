// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { QueueConnectionScopeItems } from './queue-connection-scope.ts';
import { DeliveryModeItems } from './delivery-mode.ts';
import { JobStateItems } from './job-state.ts';
import { WorkerStatusItems } from './worker-status.ts';
import { FQN } from './leyyo/namespace.ts';

defineLiteral(QueueConnectionScopeItems, FQN.of('QueueConnectionScope'));
defineLiteral(DeliveryModeItems, FQN.of('DeliveryMode'));
defineLiteral(JobStateItems, FQN.of('JobState'));
defineLiteral(WorkerStatusItems, FQN.of('WorkerStatus'));
