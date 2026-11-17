# Later phases

## From the notes (user, 2026-11-17)

- [7][mid] **Stop running handlers on shutdown**: `stopping` only frees overrun slots
  (`base/src/base.ts` near 1300 and 1875); a handler's signal is aborted only by its timeout (audit
  3, g3 M3).
- [8][low] bullmq throws a bare `BaseError` (`bullmq/src/bullmq.ts` near 406); give it a class
  (g:err.1.2).
