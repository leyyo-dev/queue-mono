# Later phases

- [1][low] **Debounced keys**: a job per key that waits until adds of the key stop for a while
  (BullMQ deduplication with `extend` / `replace`, pg-boss `sendDebounced`). A debounce means
  another thing in each library (BullMQ replaces the
  waiting job, pg-boss adds one more for the next slot), so it waits for a use that needs one
  meaning.
