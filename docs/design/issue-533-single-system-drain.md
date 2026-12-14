# Reusing queue capacity in single-item system drains

English | [日本語](./issue-533-single-system-drain.ja.md)

In [#533](https://github.com/fraktor-io/fraktor-rs/issues/533), when the system queue holds one item inside the gate, drain calls `pop_front` and keeps the queue's capacity. Multiple items continue to be taken as a batch. The baseline is `main` `d1f905a9c0aac9dfcfb78a8d97f6f60b64163508`.

## Repeated single items reallocate the buffer every time

`take_system_batch`, introduced in [#532](https://github.com/fraktor-io/fraktor-rs/pull/532), moves the queue together with its backing buffer using `mem::take` regardless of item count. After processing a single item, `run` frees the buffer, and the next enqueue allocates a new buffer inside the gate.

In a prior measurement, Suspend and Resume were alternately enqueued, scheduled, and run one message at a time on the same `MailboxCell`. Across 20,000 messages after the initial pair and 100 warmup pairs, enqueue `alloc` calls were 0 at pre-change `bd440533` and 20,000 at #532's `909274f`. The latter requested 416 bytes per allocation and freed them 20,000 times during `run` over the same interval. Scheduling and `run` both had 0 allocations. [Review comment](https://github.com/fraktor-io/fraktor-rs/pull/532#discussion_r4737652292)

## Taking items and updating the flag under the same gate

The `closed` and system flag checks at drain entry stay unchanged. Taking items happens under the same gate used by system enqueue and close. If closed, drain returns empty. If open, it clears the flag and takes items according to the current count under the same gate.

| Count inside the gate | Item taken |
| --- | --- |
| 0 | Empty |
| 1 | One message removed with `pop_front`. The now-empty queue and its capacity remain in the mailbox |
| 2 or more | FIFO sequence moved with `mem::take`. The existing `SystemBatchGuard` retains any unprocessed tail |

Processing, delivery, and payload drops happen after releasing the gate. Sends arriving after the count is decided are pushed onto the queue, and enqueue sets the flag under the same gate. If the mailbox is still open when the call returns, new arrivals are drained on the next drain after the taken sequence finishes, and before the next normal envelope.

Close stops acceptance under the gate and collects any new arrivals remaining in the queue at that point. Keeping the existing order of stop hooks and cleanup, any unprocessed items already taken are delivered in FIFO order on the existing path after the call that triggered close returns. The single-item path has no unprocessed tail. Re-entrant sends after close continue to return a rejection result to the sender.

When unwinding while open, the message whose processing was attempted counts as consumed. For multiple items, the guard prepends the unprocessed tail in FIFO order ahead of new arrivals and sets the flag under the gate. In the single-item case, new arrivals received during processing remain in the queue. On unwind after close, the unprocessed tail is dropped outside the gate. In both single-item and multi-item cases, the existing `RunGuard` returns or drops the cell, repairs the flag on unwind, clears the scheduled bit, and reschedules. Rescheduling checks the actual queue.

In the existing Quint model, all elements present in an open queue move into the taken sequence. Taking a length-1 sequence by value yields the same model queue, taken sequence, and delivery record. Buffer capacity, the real gate, and unwind after close are outside the model. [#323 design and model mapping](issue-323-mailbox-close-drain.md#5-quint-候補と再現手順)

## Locking in single-item allocation and state transitions

The allocation test uses the same input as the prior measurement. On a cell that creates neither normal envelopes nor logs, it confirms that every `run` returns to `Idle` and that Suspend and Resume are each processed 10,101 times. On the test thread being measured, it counts `alloc`, `alloc_zeroed`, `realloc`, and `dealloc` separately for enqueue, schedule, and `run`. Empty schedules and drains are also repeated 20,000 times each. The acceptance criterion is 0 enqueue allocations after warmup, where the current control fails at 20,000. Zero allocations on schedule, `run`, and empty paths are also preserved.

| Test | Observed behavior |
| --- | --- |
| New arrival during single-item processing | Immediately after taking the item, the queue is empty and the flag is cleared. A send during processing sets the flag, and new arrivals are processed once each in FIFO order before normal envelopes, with no extra scheduling after completion |
| Close during single-item processing, and unwind after close | Close collects items enqueued during processing once in FIFO order. Re-entrant sends after close are rejected, and neither tail delivery nor rescheduling occurs |
| Open unwind on single item | The attempted message is not retried, while new arrivals and the flag remain. The cell is returned, and a single rescheduled `run` processes the new arrivals |
| Existing #323 tests | Preserves delivery order, classification, counts, and sender/recipient for both multi-item taken tails and close-collected queues, captured stop-hook failures, sends during cleanup and after termination, last-child notification, and prepending old tails ahead of new arrivals on open unwind |
