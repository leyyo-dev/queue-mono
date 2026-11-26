// leyyo-define:literal
const ITEMS = ['pull', 'push'] as const;
/**
 * How the jobs of a worker reach it: the driver takes them from the queue (`pull`, a worker of the
 * driver), or the platform hands them to the application, which passes them to
 * `workers.deliver(...)` (`push`: a queue consumer of an edge runtime, a function triggered by
 * a queue, a webhook of a hosted queue).
 */
export type DeliveryMode = (typeof ITEMS)[number];
/** Every value of `DeliveryMode`. */
export const DeliveryModeItems: readonly [DeliveryMode, ...DeliveryMode[]] = ITEMS;
