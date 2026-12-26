# Quint specifications for ControlAware priority and BalancingDispatcher shared consumption (#1547)

English | [日本語](./issue-1547-mailbox-balancing-qnt.ja.md)

Pinned upstream reference: Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).
- `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala` (`ControlAwareMessageQueueSemantics` L897-916, `UnboundedControlAwareMailbox` L934-951, `BoundedControlAwareMailbox` L957-1055)
- `actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala` (shared `messageQueue`, `SharingMailbox.cleanUp`, `team` L46-125)
- `actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala` (L292-316, L440-460)

## Approach

Following `#1547`, the design splits the work into two new `.qnt` specs to keep each state space small and simplify 1:1 MBT wiring:

1. **`crates/actor/kernel/specs/interface/control_aware_mailbox_contract.qnt`** (`quint-verify/control_aware_mailbox_contract.json`)
   - Holds two queues, `controlQueue` and `normalQueue`. In bounded mode (`CAP = 3`), capacity is enforced across the combined size of both queues, matching Pekko `BoundedControlAwareMailbox.MessageQueue` (L973-1040), and overflow messages go to `deadLetters`.
   - `dequeue` always removes the head of `controlQueue` when non-empty, and removes the head of `normalQueue` only when `controlQueue` is empty.
   - Invariants: `sizeWithinCapacity`, `controlPriorityRespected`, `controlFifoPreserved`, `normalFifoPreserved`, `noMessageLostOrDuplicated`.
   - 3 negative controls: `bugNormalBeforeControlTest` (dequeues normal ahead of control), `bugExceedsCapacityTest` (exceeds bounded capacity), and `bugControlLifoTest` (dequeues control messages in LIFO order).

2. **`crates/actor/bundle/specs/balancing_mailbox.qnt`** (`quint-verify/balancing_mailbox.json`)
   - Multiple actors (`A1`, `A2`, `A3`) consume from one shared `queue`.
   - `unregister(who)` preserves the shared queue so remaining team members continue consuming, matching Pekko `SharingMailbox.cleanUp` (`BalancingDispatcher.scala:78-104`).
   - Invariants: `noDoubleConsumption` (no message is consumed twice), `noLostMessages` (no drops; `queue ∪ consumed ∪ deadLetters == produced` and pairwise disjoint), `queueWithinCapacity`, and `perActorFifoOrder`.
   - 2 negative controls: `bugDoubleConsumeTest` (two actors consume the same message) and `bugUnregisterScrapsQueueTest` (one actor leaving discards the shared queue).

## Registration

- `quint-verify/control_aware_mailbox_contract.json` (one file per entry)
- `quint-verify/balancing_mailbox.json` (one file per entry)

## Review and MBT connection (claude / claude-opus-5-5)

### Excluding `balancing_mailbox.qnt` from this PR

Fraktor does not yet implement shared-queue consumption across multiple actors (`DispatcherKind::Balancing` only checks the name during config validation, #258). Under the owner's rule that `.qnt` specs and MBT tests must be 1:1, `balancing_mailbox.qnt` and `quint-verify/balancing_mailbox.json` were excluded from this PR because no replay target exists yet. They remain in Neon's commit `1c65b6a48` and will land together with replay in the #258 implementation PR (noted on #258 and #1547). Item 2 under Approach above will be handled in that PR.

### Reviewing `control_aware_mailbox.qnt` (following quint-modeling)

- **Non-vacuity.** Built a broken mutant per invariant (table below) and verified each violates `quint run --invariant=invariant` (seed `0x1547`, 5000 traces x 20 steps). The original spec does not violate under the same conditions.
- **Mapping to production functions.** Fraktor's `BoundedControlAwareQueue` and `ControlAwareQueue` (`crates/actor/kernel/src/kernel/dispatch/`) hold two `VecDeque` instances (control and normal). `dequeue` pops control first, and the bounded variant checks combined length and returns `Err` when full (the outer mailbox then routes the message to dead letters). Upstream's bounded queue waits for `pushTimeOut` before sending to dead letters, whereas the model omits waiting.
- **Added run.** Added `controlFifoTest`. Existing runs enqueued only one control message, so they could not distinguish ordering among control messages on delivery.
- **Verification size.** In the original formulation, Apalache deep checking (10 steps) took about 190 seconds, exceeding the 90-second limit. Before lowering the step count, the state representation was revised: replaced growing lists of dequeued records and dead letters with counts and last IDs, wrote the no-loss/no-duplicate check with indices instead of sets, reduced `MAX_ID` from 7 to 5, and replaced `1.to(nextId - 1)` (which Apalache rejects) with a constant range. Even then, 10 steps took about 84 seconds and 9 steps took about 39 seconds, so `full_max_steps` was set to 9. Representing the queue without lists to return to 10 steps is tracked in #1691.
- **Per-ID conservation (PR #1699 review).** A count-only equation lets a lost message and a duplicated message cancel out. For example, if a control enqueue reuses rejected ID 4, then 4 appears in both the queue and dead letters while 5 appears nowhere, yet the counts still match. Added per-step invariant `enqueuedOwnNumber`: every accepted enqueue appends the assigned ID (`nextId - 1`) to the queue tail, every rejected enqueue counts into dead letters, and every dequeue pops the head. Starting from empty queues, each step places each ID in exactly one location, so per-ID conservation holds inductively.
  - Also tested tracking each ID's location explicitly (via sets or an ID-to-location map). Under the same workload, 9-step deep checking grew from about 42 seconds to 104-143 seconds, exceeding the 90-second cap, so it was not adopted. With `enqueuedOwnNumber`, 9 steps stayed at about 41 seconds.
  - Added negative-control action `enqueueControlBugReusesRejectedId`, run `bugReusesRejectedIdTest`, and matching mutant `control_reuses_rejected_id`. The mutant targets `boundedOverflowToDeadLettersTest`, which gained one trailing dequeue so the mutant's 4 disagrees with the real system's 5.

### Rust replay

`crates/actor/kernel/src/kernel/dispatch/control_aware_mailbox_mbt_test.rs` (under `message_queue` tests) replays fixtures from `scripts/quint_fixtures/control_aware_mailbox.py` against a capacity-3 `BoundedControlAwareQueue` for `init` and a `ControlAwareQueue` for `initUnbounded`. Because `Envelope` is an internal kernel type, the test lives in the kernel test suite (CI `kernel-no-std` job). At each step, it compares the dequeued message, whether the last enqueue was rejected, and queue counts. All 4 positive runs pass (the 3 runs that invoke buggy actions are excluded; reasons are recorded in `mbt-replays/control-aware-mailbox.json`).

| Mutant | Target run | Rejecting step |
|:---|:---|:---|
| `normal_before_control` | `priorityAndFifoTest`, `controlFifoTest` | Dequeue while control is waiting: mutant pops normal, real system pops control |
| `control_exceeds_capacity` | `boundedOverflowToDeadLettersTest` | Control enqueue while full: mutant accepts, real system rejects |
| `control_lifo` | `controlFifoTest` | First dequeue: mutant returns 3, real system returns 1 |
| `control_reuses_rejected_id` | `boundedOverflowToDeadLettersTest` | Final dequeue: mutant returns rejected 4, real system returns 5 |
