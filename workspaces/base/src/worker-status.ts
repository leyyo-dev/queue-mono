// leyyo-define:literal
const ITEMS = ['running', 'starting', 'paused', 'down'] as const;
/**
 * How a worker of the pod is doing: it takes jobs (`running`), its start is under way
 * (`starting`), a pause of the hub holds it (`paused`), or it should take jobs and does not
 * (`down`: it ended by itself, or a resume failed and is tried again in the background).
 */
export type WorkerStatus = (typeof ITEMS)[number];
/** Every value of `WorkerStatus`. */
export const WorkerStatusItems: readonly [WorkerStatus, ...WorkerStatus[]] = ITEMS;
