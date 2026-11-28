// leyyo-define:literal
const ITEMS = ['process', 'request'] as const;
/**
 * How long the client of a queue connection lives (`connectionScope` of the options): `process`,
 * opened once (at bootstrap when eager, else on the first call) and shared by every call until
 * shutdown (Node.js); `request`, one per request, for a runtime that forbids reusing a socket across
 * requests (Cloudflare Workers).
 */
export type QueueConnectionScope = (typeof ITEMS)[number];
/** Every `QueueConnectionScope`. */
export const QueueConnectionScopeItems: readonly [QueueConnectionScope, ...QueueConnectionScope[]] =
  ITEMS;
