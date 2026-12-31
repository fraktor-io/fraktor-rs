# Design Note: #1385 `BoundedBlockingQueue`, `BoundedPriorityMailbox`, and `BoundedStablePriorityMailbox`

English | [日本語](./issue-1385-bounded-blocking-queue-and-priority-mailboxes.ja.md)

- **Target issue**: [#1385](https://github.com/fraktor-io/fraktor-rs/issues/1385)
- **Upstream (Pekko `v2.0.0`)**:
  - `actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala` (299 lines total)
  - `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:780-846` (`BoundedPriorityMailbox`, `BoundedStablePriorityMailbox`)
  - `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala` (62 cases: 21 already ported, 41 remaining)
- **PR split**: PR 1 delivers the queue and the 41 remaining spec cases (Refs #1385). PR 2 delivers the two priority mailboxes (Closes #1385).

Changes from the initial draft (written by Neon from upstream alone) are summarized in Section 6.

## 1. Summary

Upstream `BoundedBlockingQueue` is ported into `kernel::bounded_blocking_queue`. Accepting an external backing queue allowed all 8 Category B cases to be ported without exclusion. All 62 spec cases pass against `BoundedBlockingQueue` with zero `#[ignore]`. The 21 previously ported cases continue to run against the mailbox queues (`BoundedQueue`, `BlockingBoundedQueue`) as well.

| Decision (#1385) | Resolution | Newly portable cases |
|---|---|---|
| Accept a backing queue? | Yes: `new(max_capacity, backing: Option<B>, locks, conditions)` with `B: BackingQueue<E>`. | `Constructor` L50, L56, L74; `drainTo` L544, L551 |
| Iterator removal | Not prevented by the type system. `BoundedBlockingQueueIterator::remove` panics if there was no preceding `next`. | `iterator` L652, L663 |
| Replacing `null` | Backing queue and drain target take `Option`, and `None` panics just like upstream `null`. Nullable elements are represented by `E = Option<T>` (`poll` returns `Option<Option<T>>`, keeping empty distinct from `None`). | `Constructor` L50; `drainTo` L537; `put` L93, `offer` L247 |

## 2. Types and locations

| Location | Type | Upstream |
|---|---|---|
| `fraktor-actor-port/src/queue_condition.rs` | `QueueCondition` (trait) | `java.util.concurrent.locks.Condition` |
| `fraktor-actor-port/src/queue_condition_factory.rs` | `QueueConditionFactory` (trait) | `lock.newCondition()` |
| `fraktor-actor-port/src/condition_ticket.rs` | `ConditionTicket` | Waiter ticket (see Section 3.2) |
| `fraktor-actor-adaptor-std/src/condvar/queue_condition.rs` | `CondvarQueueCondition` | `ReentrantLock` condition (backed by `std::sync::Condvar`) |
| `fraktor-actor-adaptor-std/src/condvar/queue_condition_factory.rs` | `CondvarQueueConditionFactory` | Same |
| `fraktor-actor-kernel/src/kernel/bounded_blocking_queue/blocking_queue.rs` | `BoundedBlockingQueue<E, B>` | `BoundedBlockingQueue` |
| `.../bounded_blocking_queue/backing_queue.rs` | `BackingQueue<E>` (trait, implemented for `VecDeque<E>`) | `backing: java.util.Queue` |
| `.../bounded_blocking_queue/drain_target.rs` | `DrainTarget<E>` (trait, implemented for `Vec`, `VecDeque`, `&BoundedBlockingQueue`) | `Collection` in `drainTo` |
| `.../bounded_blocking_queue/snapshot_iterator.rs` | `BoundedBlockingQueueIterator` | Anonymous class in `iterator()` |
| `.../bounded_blocking_queue/tagged.rs` | `Tagged<E>` (backing queue element with monotonic insertion ID) | Upstream element reference (identity compared by `eq`) |

The kernel depends only on the `QueueCondition` port, while `Condvar` lives in `adaptor-std`, keeping the kernel `no_std`. Each file defines one public type with zero `syn-check` suppressions.

Public operations follow Rust naming for upstream methods: `put`, `take`, `offer` (`Result<(), E>`, returning the element when full in place of upstream `false`), `offer_timeout`, `poll`, `poll_timeout` (`None` replaces upstream `null`), `remove`, `contains`, `clear`, `remaining_capacity`, `len`, `is_empty`, `peek`, `drain_to`, `drain_to_max`, `contains_all`, `remove_all`, `retain_all`, `to_vec` (`toArray`), and `iterator`.

## 3. Locking and waiting

### 3.1 Reentrant lock (#1767)

Upstream calls backing-queue methods and element `equals` while holding a `ReentrantLock`. A caller holding the lock can reenter the same queue (for example, a `drainTo` target's `add` reading `size()` on the source queue). In fraktor's kernel, user code must never run inside a `LockCell::with` closure (invariant I16 in `docs/design/issue-234-multithread-executor.md`, with no exceptions).

We therefore added a reentrant lock `kernel::sync::ReentrantCell` (owner decision, 2026-12-07, following the 11/26 principle "mirror upstream when Rust can express the same semantics").

- The inner `LockCell` stores only the current owner (caller context) and recursion depth. Operations inside `with` update only those two fields, preserving I16 without exception.
- The value (the backing queue) lives in an `UnsafeCell`, borrowed by the lock holder for a single operation via `Entered::borrow`. A borrow flag panics if re-borrowed while an active borrow exists.
- Callers are identified through `ExecutionHost::unique_context_id`, a proof that only `unsafe` code makes. Until #3866 it was `ExecutionHost::context_id`, but any safe host can give two threads the same name there, and both would then borrow the backing queue. The same caller increments depth and enters immediately; other callers spin until the lock is free.
- Just like `Condition.await`, waiting releases all recursion levels (`suspend`) before blocking and reacquires the same depth on wakeup (`resume`). Unwinding during a wait also restores the outer depth.
- `unsafe` (`UnsafeCell` access and `Send`/`Sync` impls) is confined to three sites in this module, each documented with a `SAFETY` comment. No `unsafe` was added elsewhere in the kernel.

This design preserves the following upstream behaviors:

- Calling `len()`, `offer()`, and similar methods on the source queue from a drain target's `add` (`bounded_blocking_queue_reentry_test.rs`).
- Other threads blocking until `drainTo` finishes (matching upstream locking; verified in the same test).
- Calling the backing queue, element equality, and both conditions in the exact order upstream uses under the lock. Call logs recorded by the spec (`getSize`, `offer`, `poll`, `signal`, `await`) match upstream.

Two differences from upstream remain, both recorded in `docs/pekko-differences/`:

- **Reentrancy from inside a single backing-queue call.** Calling back into the same queue from inside a backing-queue method or an element's `equals` panics on the borrow flag. In upstream, mutating the queue while iterating the backing queue (`removeAll`, `retainAll`, iterator `remove`) can throw `ConcurrentModificationException` from `java.util`. Rust forbids two simultaneous mutable references to the same backing queue.
- **Hosts that do not identify callers.** On a host whose `unique_context_id` returns `None` (such as `NoopExecutionHost` when `std` is disabled, `EmbassyExecutionHost`, or a host that only names its contexts, #3866), reentrancy cannot be recognized and a recursive call waits on itself forever. Owner decision classified this as an environment difference (2026-12-07, owner-approved; precedents #730, #737). Any `no_std` host that returns a `unique_context_id` matches upstream.

Verification: 6 tests in `reentrant_cell_test.rs` (same-caller reentrancy, borrow flag, cross-thread blocking, full-depth suspend and resume, depth restoration on unwind, unidentified context) and 2 tests in `blocking_queue_test.rs` (reentrancy from drain target, two-thread alternating operations) passed under Miri (`-Zmiri-many-seeds=0..8`) with zero undefined behavior. Loom is not used because it only explores types built on its own atomics and threads, and there is no seam to replace `LockCell`'s `RawLock` (port spin lock) and `portable_atomic` with Loom primitives.

### 3.2 Why `Condition.await` is split into two steps

Java's `await` releases the lock and begins waiting atomically in one call. Because the kernel lock uses a closed-interval API, it cannot release the lock mid-closure. `QueueCondition` therefore splits waiting into two steps:

1. While holding the queue lock, call `enroll` to join the wait queue and receive a `ConditionTicket`.
2. Release all recursion levels of the lock, then wait on the ticket with `await_signal` (`await`) or `await_signal_for` (`awaitNanos`, returning remaining time).

`signal` and `signal_all` are called while holding the lock, matching upstream. A notification arriving between step 1 and step 2 is delivered to the enrolled ticket so step 2 returns immediately without losing the wakeup. `CondvarQueueCondition` unit test `a_signal_between_enroll_and_await_is_not_lost` verifies this. Signals wake waiters in FIFO enrollment order (matching Java's `ReentrantLock` condition). Timed-out waiters leave the queue so subsequent signals reach the next waiter.

The condition owns its clock. `await_signal_for` returns remaining time just like upstream `awaitNanos`. Because upstream `awaitNanos` also accounts for time spent reacquiring the lock, the kernel measures lock reacquisition time via `ExecutionHost::wait_time` and subtracts it from the remaining time. Spec helpers `manualTimeControl` and `advanceTime` map directly to a test condition carrying its own clock.

## 4. Mapping exceptions

Following repository convention (unrecoverable exceptions become panics), places where upstream throws `IllegalArgumentException`, `NullPointerException`, `IllegalStateException`, or `require` failures panic in Rust. Tests verify them with `#[should_panic(expected = ...)]`.

| Upstream | Rust |
|---|---|
| `new(_, null)` (L32) | Panics when `backing` is `None`: `"Backing Queue may not be null"`. |
| `require(maxCapacity > 0)`, `require(b.size() == 0)`, `require(b.remainingCapacity >= maxCapacity)` (L34-39; check order depends on whether backing is a `BlockingQueue`) | Panics (`requirement failed: ...`). Uses the `BlockingQueue` check order when `BackingQueue::remaining_capacity` is `Some`. |
| `drainTo(null)`, `drainTo(this)`, `drainTo(backing)` (L192-194) | Panics. Self and backing queue identity are checked by storage address (`storage_address`), matching upstream `eq`. |
| Iterator `remove()` before `next()` or twice in a row (L262) | Panics: `"IllegalStateException: ..."`. |
| `put(null)`, `offer(null)` | Unrepresentable by types. Elements are passed by value, and `E = Option<T>` allows `None` as a valid element (Section 1). |

Upstream `offer` returning `false` is a recoverable full-queue signal, so it maps to `Err(element)`, returning the element to the caller.

## 5. Tests

### 5.1 All 62 spec cases

`mod bounded_blocking_queue` in `crates/actor/bundle/tests/bounded_queue_spec.rs` ports upstream `QueueSetupHelper`:

- `TestBackingQueue`: Mirrors upstream `TestBackingQueue`, recording `poll`, `offer`, and `size`. Handles share storage so tests can insert directly like upstream `backingQueue.offer`. `is_empty` calls `size` by default (matching Java `LinkedList.isEmpty`), so `getSize` during `take` is also recorded.
- `TestCondition`: Mirrors upstream `TestCondition`, recording `signal` and waits (at `enroll`), and omitting `signalAll`. `manual_time_control` and `advance_time` match upstream.
- `Pending`: Mirrors upstream `Future` (single-thread-per-task `DefaultExecutionContext`) and `mustBlockFor`.

Both the 41 Category B/C cases and the 21 previously ported cases were written directly from upstream test bodies, including elements, capacities, expected values, and call-order checks.

### 5.2 Quint and MBT

`crates/actor/kernel/specs/interface/bounded_blocking_queue_contract.qnt` models waiters and both conditions. States are observed when every caller has either returned or is waiting on a condition, and re-checking after wakeup is split into `wakePutter` and `wakeTaker`.

- Invariants: `bounded` (never exceeds capacity), `noLostWakeup` (at quiescent states, waiting putters see a full queue and waiting takers see an empty queue), and `oneWokenAtATime`.
- Negative controls: `bugSignalDroppedTest` (`take` omits `notFull` signal), `bugPollNoSignalTest`, `bugPutNoSignalTest`, and `bugNoRecheckTest` (woken putter skips re-checking size).
- Replay: `crates/actor/bundle/tests/bounded_blocking_queue_mbt_test.rs` replays 10 positive runs against the real queue and threads, and rejects all 4 mutant runs on state mismatch. Registered in `mbt-replays/bounded-blocking-queue*.json`, `quint-verify/bounded_blocking_queue_contract.json`, and `ledger/mbt-targets/test-1385.json`.

`clear` is enabled only when at most one putter is waiting. Waking two putters concurrently lets the OS scheduler pick which borrows the queue first, making replay order nondeterministic.

## 6. Changes from the initial draft

| Initial draft | Change | Reason |
|---|---|---|
| Return failures as `Result<_, BoundedBlockingQueueError>` | Changed to panic | Repository convention (unrecoverable exceptions panic). |
| `QueueCondition::wait_unbounded(&mut spin::MutexGuard)` | Split into `enroll` and `await_signal` / `await_signal_for` | `port` has no dependencies, and kernel locks use closed intervals without exposing guards (Section 3.2). |
| Call backing queue and element equality under the lock | Replaced with `ReentrantCell` (first PR used a checkout model that could not reenter) | Preserves both I16 and upstream reentrancy (Section 3.1). |
| Dedicated `drain_to_queue_self()` method | Implemented `DrainTarget` for `&BoundedBlockingQueue` | Allows writing upstream `drainTo(queue)` directly. |
| Case bodies (time checks, missing call-order checks, differing elements and capacities) | Rewritten from upstream bodies | Exact upstream parity. |
| Block in priority mailbox `enqueue` via `offer_timeout` | In PR 2, `enqueue_classified` inserts without blocking and `wait_for_room` handles waiting | Mailboxes must never block inside the gate (`MessageQueue::wait_for_room` docs). |

## 7. Bounded priority mailboxes (PR 2)

Upstream `BoundedPriorityMailbox` and `BoundedStablePriorityMailbox` (`Mailbox.scala:780-846`) wrap a priority queue in `BoundedBlockingQueue`, and `BoundedQueueBasedMessageQueue.enqueue` (`Mailbox.scala:584-592`) waits up to `pushTimeOut` via `offer` when full. In fraktor, this follows the same shape as the unbounded `PriorityQueue` (distinguishing the two variants with a `stable` boolean).

| Upstream | fraktor |
|---|---|
| `BoundedPriorityMailbox(cmp, capacity, pushTimeOut)` | `BoundedPriorityQueue::new(priority, capacity, push_time_out, locks, conditions)` |
| `BoundedStablePriorityMailbox(cmp, capacity, pushTimeOut)` | `BoundedPriorityQueue::new_stable(...)` |
| `new PriorityQueue[Envelope](11, cmp)` | `PriorityBackingQueue::new()` (order of equal elements unspecified) |
| `new StablePriorityQueue[Envelope](11, cmp)` (`PriorityQueueStabilizer`) | `PriorityBackingQueue::stable()` (equal elements keep FIFO order) |
| `PriorityGenerator` (`Comparator[Envelope]`) | Priority function `Fn(&Message) -> MessagePriority`, called outside the lock in `classify` (I16, same as `PriorityQueue`). |

Users implement `MessageQueueFactory` and attach it to a dispatcher or mailbox via `MailboxKind::Custom` (same usage as `PriorityQueue`).

- **Where waiting happens.** Fraktor mailboxes enqueue inside the gate and wait outside the gate (`MessageQueue::wait_for_room` docs). `enqueue_classified` therefore uses non-blocking `offer`, while the waiting portion of upstream `offer(handle, pushTimeOut)` runs in `wait_for_room` via `BoundedBlockingQueue`'s `pub(crate) fn wait_for_room` (checks size and enrolls on `notFull` if full). A zero `push_time_out` does not wait (matching upstream 0-timeout `offer`). `Duration::MAX` waits indefinitely, matching `put`.
- **On close.** `drain` extracts elements with non-signaling `take_all`, and waiting senders are woken outside the gate by `wake_waiting_senders` (`signalAll` on `notFull`), matching upstream `cleanUp`'s `drainTo` calling `signalAll` on `notFull`.
- **Zero capacity.** Because upstream `BoundedBlockingQueue` throws `IllegalArgumentException` on `require(maxCapacity > 0)`, `new` and `new_stable` panic.

### 7.1 Tests

- Ported `PriorityDispatcherSpec` (2 cases) and `StablePriorityDispatcherSpec` (2 cases) into `priority_dispatcher_spec.rs` and `stable_priority_dispatcher_spec.rs`. As in upstream, a child actor sends 100 messages to itself (200 for stable) and reorders them through the dispatcher's priority mailbox. Upstream `Random.shuffle` was replaced with a fixed-seed shuffle for reproducible failures.
- MBT: Replays the 7 `bounded_blocking_queue.qnt` runs with no waiting takers against `BoundedPriorityQueue` through the mailbox protocol (sender thread looping `enqueue` and `wait_for_room`, plus `dequeue`, `drain`, and `wake_waiting_senders`) in `bounded_priority_queue_replays_the_runs_through_the_mailbox_protocol`. Three mutants (`signal_dropped`, `poll_no_signal`, `no_recheck`) are rejected. Because mailbox receivers do not block waiting for messages, runs with waiting takers do not apply.
- Implementation negative controls: Four mutations (`wait_for_room` not waiting, `wake_waiting_senders` doing nothing, reversed priority comparison, omitting `enroll` before waiting) fail the replay, and a mutation breaking stable ordering fails the bounded case in `StablePriorityDispatcherSpec`.

## 8. Iterator `remove` and element identity (#1768)

Upstream iterator `remove` (`BoundedBlockingQueue.scala:265-276`) locates and removes the element returned by `next` using reference identity (`eq`). Because Rust elements are values without reference identity, the queue stores elements in the backing queue as `Tagged<E>` (element plus monotonic insertion sequence number).

- Sequence numbers come from a single global counter in `Tagged::new`, and `Clone` preserves the same sequence number. Two separately inserted elements never share a sequence number, matching distinct upstream objects. However, if the same reference (such as the same `Arc` for `E = Arc<T>`) is reinserted after taking a snapshot, upstream `eq` removes the new insertion, whereas this implementation assigns a new sequence number and does not remove it. Because the queue takes elements by value, a reinsertion counts as a separate insertion.
- `PartialEq` and `Ord` on `Tagged` compare the inner element (matching upstream `equals` and comparator). Only `is_same_as` inspects the sequence number.
- `BackingQueue` lookup and removal methods therefore take predicates (`remove_first`, `any`, `retain_where`) instead of `==`-based `remove` and `contains`. Queue `remove`, `contains`, `containsAll`, `removeAll`, and `retainAll` use element `==`, while iterator `remove` matches by sequence number.
- Tests: 2 tests in `bounded_blocking_queue_reentry_test.rs` (reinserting an equal value after snapshot does not remove the reinserted copy; when two equal values exist, `remove` deletes the one last returned by `next`). Switching removal back to `==` fails both tests.

## 9. Reinserting the same reference (#1953)

The sequence numbers in Section 8 distinguish insertions, whereas upstream `eq` distinguishes objects. If the same reference (such as the same `Arc` for `E = Arc<T>`) is removed and reinserted after taking a snapshot, upstream iterator `remove` deletes it while sequence-number matching does not. Because stable Rust has no specialization, generic `E` cannot inspect reference identity by default.

Per owner decision, we added an optional comparator hook `BoundedBlockingQueue::with_identity(fn(&E, &E) -> bool)`:

- On a queue configured with `with_identity`, iterator `remove` deletes the first element for which the predicate reports "same object", matching upstream. For `Arc` elements, pass `Arc::ptr_eq`.
- Without `with_identity`, the queue continues to compare by sequence number. Because value types have no reference identity, a reinserted identical reference stays as a distinct insertion. By owner approval (2026-12-07, owner-approved), this difference is recorded as an environment difference in `docs/pekko-differences/`.
- No extra trait bounds are added on `E`. Callers who do not use `with_identity` see no change.
- Mailbox elements (`PrioritizedEnvelope`) hold non-`Clone` envelopes by value and do not expose an iterator, so this difference cannot occur on mailboxes (documented with `file:line` references in #1953).

Tests: 3 tests in `bounded_blocking_queue_reentry_test.rs` (with `with_identity`, removes the reinserted same `Arc`; with `with_identity`, does not remove a different `Arc` with the same value; without `with_identity`, leaves the reinserted same `Arc`). In Quint, `crates/actor/kernel/specs/interface/bounded_blocking_queue_iterator_contract.qnt` represents each element as `(value, object, insertion)` with invariant `removeTakesTheSameObject` requiring `remove` to delete only the first element matching the same object. Negative controls are `by_insert_only` (pre-fix behavior) and `by_value`. `bounded_blocking_queue_iterator_mbt_test.rs` replays positive runs against a real queue configured with `with_identity(Arc::ptr_eq)` and rejects both mutants on `remove` step mismatch.
