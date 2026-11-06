// samet-define:literal
const ITEMS = ['waiting', 'delayed', 'active', 'completed', 'failed'] as const;
/**
 * Where a job is: `waiting` for a worker, `delayed` until its time or its next try, `active` in a
 * worker, `completed`, or `failed` after its last try (it is kept, as the dead letters of the queue).
 */
export type JobState = (typeof ITEMS)[number];
/** Every `JobState`, in the order a job goes through them. */
export const JobStateItems: readonly [JobState, ...JobState[]] = ITEMS;
