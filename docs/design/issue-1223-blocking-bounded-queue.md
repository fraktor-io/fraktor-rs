# Design: #1223 Stage 5b BlockingBoundedQueue (default bounded pushTimeOut > 0 wait)

English | [日本語](./issue-1223-blocking-bounded-queue.ja.md)

This document covers [#1223](https://github.com/fraktor-io/fraktor-rs/issues/1223). It corresponds to sub-stage 5b of the split of #234 Stage 5 ([#256](https://github.com/fraktor-io/fraktor-rs/issues/256)) into 5a, 5b, and 5c, described in §11.14.3 of [`issue-234-multithread-executor.md`](issue-234-multithread-executor.md) (on the #256 branch). Prerequisite design sections are §3.2 (closing gate) and §11.8 L2 of that document.

## 1. Upstream (Pekko v2.0.0)

| Location | Behavior |
|:---|:---|
| `dispatch/Mailbox.scala:581-595` | `BoundedQueueBasedMessageQueue.enqueue`. If `pushTimeOut >= 0`, calls `queue.offer(handle, pushTimeOut)` and on `false` sends `deadLetters.tell(DeadLetter(msg, sender, receiver), sender)` on the sender thread. If negative, calls `queue.put` (waits indefinitely). |
| `dispatch/Mailbox.scala:628-653` | `BoundedDequeBasedMessageQueue`. `enqueue` and `enqueueFirst` wait the same way. |
| `dispatch/Mailbox.scala:729-750` | `BoundedMailbox(capacity, pushTimeOut)`. Uses `LinkedBlockingQueue(capacity)` and reads `mailbox-capacity` and `mailbox-push-timeout-time` from config. |
| `dispatch/Mailboxes.scala:220-226` | `bounded` reads from config; `bounded-capacity:N` uses `Duration.Zero` (no wait). |
| `reference.conf:689-694` | `mailbox-push-timeout-time = 10s`. |

`LinkedBlockingQueue.offer(e, timeout)` waits on `notFull` while full, rechecking space on each wakeup and enqueuing if space is available. It checks space before reporting timeout even when the deadline has expired. Each `poll` signals `notFull`.

## 2. Current state in fraktor (main `2824b00e7`)

- No bounded queue waits (`BoundedQueue`, equivalent to `pushTimeOut = 0`). When full, `Mailbox::enqueue` returns the envelope and the sender thread forwards it to dead letters (#246, #286).
- Closed state lives on the mailbox gate rather than the queue. Senders check closed state inside the gate before enqueuing, and closing drains inside the gate (§3.2, `LateEnqueue` negative control).
- Queues are created in the kernel (`build_mailbox_with_capacities` in `executor_value.rs`), and `MailboxDefinition` carries no push timeout.
- Only `ManualExecutor` drives mailboxes; there are no pool threads yet (added in 5a).

## 3. Shape

### 3.1 Kernel: wait outside the gate, recheck inside the gate (§11.8 L2)

`Mailbox::enqueue` alternates a single `offer` inside the gate with waiting outside the gate.

```text
spent = 0
loop
  inside gate: Closed if closed, Accepted if room (enqueue), Full if full
  Accepted -> Ok
  Closed   -> Err (send to dead letters)
  Full     -> outside gate: queue.wait_for_room(&mut spent)
              false (timed out) -> Err (send to dead letters); true -> retry offer
              (return to the gate to re-offer after either wakeup or a sleep slice)
```

- Waiting happens outside the gate; holding the gate while waiting would block both closing and dequeuing (§3.2).
- After waking, the sender rechecks both closed state and available space inside the gate. If another sender took the slot, it waits again for the remaining timeout.
- Closing closes and drains the queue inside the gate, then calls `MessageQueue::wake_waiting_senders` outside the gate to wake all waiting senders, avoiding signaling while holding a lock (AGENTS.md rule against running callbacks under locks). Woken senders see the closed gate and route to dead letters. Because the queue is empty after `drain`, any sender entering wait before wakeups run observes free space, returns to the gate, and sees the closed state.
- Shared-queue Balancing mailboxes continue to enqueue directly without passing through the gate.

Add `wait_for_room(&self, spent: &mut Duration) -> bool` with a default implementation to the public `MessageQueue` trait. Upstream has no 1:1 method because waiting lives inside `BlockingQueue.offer(handle, timeout)`, whereas fraktor needs an explicit wait hook outside the gate. The default implementation returns `false` without waiting (zero timeout), while user queues can wait like upstream `BoundedMessageQueueSemantics`. For the same reason, add `wake_waiting_senders(&self)` (default no-op) to wake waiters outside the gate after close, matching upstream `drain` signaling `notFull`. Existing signatures stay unchanged (operational approval, 2026-12-05).

### 3.2 Kernel `BlockingBoundedQueue` and wait port

The table in §3.2 originally placed `BlockingBoundedQueue` in an adaptor. After #931 split the crates, `adaptor-std` may depend only on `port` (`scripts/check_crate_dependencies.py`) and cannot implement kernel `MessageQueue`. We therefore use the following layout.

| Location | Type | Responsibility |
|:---|:---|:---|
| kernel `dispatch` | `BlockingBoundedQueue` (public) | Upstream `BoundedMailbox.MessageQueue`: `VecDeque`, capacity, push timeout, and a list of waiting sender signals protected by the same `LockCell` as the queue |
| port (existing) | `ExecutionHost::wait_time`, `ExecutionHost::new_wait_signal` | Creates one signal per waiting sender and measures elapsed wait time with the wall clock |
| adaptor-std (existing) | `StdExecutionHost` | `Instant` and Condvar signal |

No new port trait is added. Each waiting sender inserts its own signal into the queue's waiter list; `dequeue` (when taking an item) and `wake_waiting_senders` drain the list and notify every signal, matching `notFull.signalAll`. Because each sender has its own signal, one waiter clearing its flag cannot cause another waiter to miss a wakeup (`WakeSignal` clears the flag for the single waiter). Flags set before sleep persist, so notifications between registration and sleep are never lost.

`wait_for_room` follows the same order as `LinkedBlockingQueue.offer`.

1. If room is available, return `true` (check room before timeout).
2. If `spent` has reached the push timeout, return `false`.
3. If the host lacks a clock or wait signal, return `false` (same as zero timeout on non-waiting hosts).
4. Under the queue lock, if still full, append the signal to the waiter list; if room is available, return `true`.
5. Sleep for the remaining time (capped at 1 second per slice, for the same reason as `WaitDeadline`), remove the signal from the list, add elapsed time to `spent`, and return `true`.

The kernel never blocks threads directly; only the host signal sleeps. Inside the lock only values move; calling `notify` on signals and dropping removed signals both happen outside the lock (I16).

### 3.3 Rejected alternatives

| Alternative | Reason rejected |
|:---|:---|
| Put `BlockingBoundedQueue` in `adaptor-std` | Violates #931 crate dependency direction |
| Add a new port trait (generation-counting wait signal) | Per-sender `new_wait_signal` already models it (operations directive, 2026-12-05) |
| Share one `WakeSignal` per queue | One waiter clears the flag, leaving other waiters asleep |
| Wait inside the gate | Blocks closing and dequeuing (§3.2) |

## 4. Boundary with 5a

This PR (part 1, Refs #1223) does not depend on 5a (#256). Part 2 (Closes #1223) lands after 5a merges.

| Piece | When | Reason |
|:---|:---|:---|
| Gate wait loop, `MessageQueue::wait_for_room`, `BlockingBoundedQueue`, `bounded_push_wait.qnt`, Rust replay, and negative controls | Part 1 (this PR) | Self-contained in kernel; waiting is verified from another thread using the test host's signal |
| Store push timeout on `MailboxDefinition`, default `bounded` and `bounded-queue-based` to 10s, wire `BlockingBoundedQueue` when timeout > 0 | Part 2 | Without pool threads, a full `tell` blocks for the full timeout before going to dead letters, breaking existing tests such as `bounded_mailbox_overflow_test.rs` |
| Negative push timeout (upstream `queue.put`, indefinite wait) | Part 2 | Enters via configuration alongside wiring |
| Bounded deque `enqueue` / `enqueueFirst` waiting and starting-router enqueue (`send_after_routing_check`) waiting | Part 2 | Lands with wiring; keeps non-waiting behavior until then |
| Actor-level test that rejected full envelopes go to dead letters on the sender thread (#256 comment, #286) | Part 2 | Requires another thread driving the mailbox while the sender waits |
| Restore `test_dead_letters` in `actor_with_bounded_stash_spec.rs` to the upstream 500ms wait | Part 2 | Same reason |
| Remove the `pushTimeOut` row from `docs/pekko-differences.md` | Part 2 | Upstream behavior takes effect only after wiring |

One interaction must be checked with 5a (and 5c) in part 2. If a thread holding the system permit (such as `tell` inside `receive`) waits on a full queue, under 5a the thread driving that mailbox also waits for the permit, so the sender waits the full timeout and then routes to dead letters. In upstream, another thread drives the mailbox and frees space. Finite timeouts cannot deadlock (W1 in §11.14.4 governs permit waiting, not queue waiting), whereas a negative (indefinite) timeout will deadlock. Part 2 records this as a temporary difference in `docs/pekko-differences.md`, and 5c (#1224) removes it.

## 5. Quint and MBT

The spec is the new [`bounded_push_wait.qnt`](../../crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt). `mailbox_scheduling.qnt` models reservation bits without queue contents or waiting senders, and `bounded_stash.qnt` models stash capacity, so this spec is kept separate.

| Item | Details |
|:---|:---|
| State | Queue (capacity 1), closed flag, wakeup counter `epoch`, 3 sender phases (`Idle`, `Gap` between leaving the gate and entering wait, `Blocked`, `Retrying`, `Done`) plus sleep `epoch`, delivered items, dead letters |
| Actions | `offer` (inside gate), `enterWait` (check room or sleep under queue lock), `wake` (woken sender returns to gate), `sleepEnds` (sleep slice ends and returns to gate), `timeOut` (sender outside gate with no room and expired timeout goes to dead letters; room takes precedence over timeout), `dequeue` (wakes all), `close` (closes, drains, and wakes all; modeled as one step even though Rust wakes outside the gate) |
| Invariants | `withinCapacity`, `noLateEnqueue` (queue is empty once closed), `noLossNoDuplication`, `closeWakesWaiters` (all sleeping senders are woken once closed), `roomWakesWaiters` (same when room exists) |
| Negative controls | `LateEnqueue` (woken sender enqueues without checking closed state; breaks `noLateEnqueue`), `CloseNoWake` (close does not wake waiters; breaks `closeWakesWaiters`); both verified by runs |

Rust replay lives in `crates/actor/kernel/src/kernel/dispatch/bounded_push_wait_mbt_test.rs`. It drives the real `Mailbox` gate (`offer`, `close`) and real `BlockingBoundedQueue` (`wait_on`, `dequeue`, `drain`), passing a recording signal instead of the host signal. Model `epoch` maps to each sleeping sender's "woken since sleeping" state. Negative controls replay mutant traces produced with `initWith(LateEnqueue)` and `initWith(CloseNoWake)` and verify that Rust replay rejects both (`bounded_push_wait_rejects_each_mutant`).

Real waiting (using the test host's Condvar signal and clock) is verified with a sender waiting on another thread (`blocking_bounded_queue_test.rs` and mailbox tests in the replay test file).

## 6. Commands run and results (2026-12-05, quint 0.32.0)

| Command | Result |
|:---|:---|
| `quint test crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt` | 6 passed |
| `quint run --invariant=invariant --max-steps=20 --max-samples=10000 crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt` | No violations |
| `quint run --init=initLateEnqueue --invariant=invariant --max-steps=20 --max-samples=10000 crates/actor/kernel/specs/impl/bounded_push_wait_impl.qnt` (same for `--init=initCloseNoWake`) | Both find violations |

Rust tests are verified in branch CI while local Rust builds are paused, with results recorded in the PR.
