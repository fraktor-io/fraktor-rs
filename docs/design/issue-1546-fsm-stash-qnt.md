# Quint extension for FSM Stash integration and `nextStateData` lifecycle (#1546)

English | [日本語](./issue-1546-fsm-stash-qnt.ja.md)

Pinned upstream reference: Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).
- `actor/src/main/scala/org/apache/pekko/actor/FSM.scala` (`nextStateData` L719-725, `makeTransition` L886-914)
- `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTransitionSpec.scala` (L143 `make previous and next state data available in onTransition`, L180 `not leak memory in nextState`)
- `actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMWithStashActorTest.java` (L34-82 `canCreateFSMWithStash`)

## Approach

Extended the existing `crates/fraktor-actor/specs/fsm_transition.qnt` (already registered in `quint-verify/fsm_transition.json`), keeping the existing transition-listener contract (`subscribe`, `unsubscribe`, `stopListener`, `processNotice`, `tick`, `stay`) and adding two behaviors:

1. **`stateData` and `nextStateData` lifecycle (`FSM.scala:719-725, 893-899`).**
   - `tick` and `unstashAndGoto` record `(transitionPrevData, transitionNextData)` observed inside `onTransition` and always clear `nextStateData' = NoData` when the transition ends.
   - `stay` and `stashWork` do not run `onTransition`, and `nextStateData` stays `NoData`.
2. **FSM and Stash integration (`AbstractFSMWithStashActorTest.java:34-82`).**
   - `stashWork` runs `stash()` and `stay()` in the initial state (`state == 0`), capped at 2 stashed messages to bound the state space.
   - `unstashAndGoto` runs `unstashAll()` and `goto(1)` when `state == 0` and `stash.length() > 0`, moving the stashed queue to the front of `mailbox` in FIFO order and transitioning to the new state (`state == 1`).
   - `deliverUnstashed` delivers the head stashed message from `mailbox` in the current `state`. Because Pekko `unstashAll()` prepends to the mailbox, `tick`, `stay`, and `stashWork` are guarded by `mailbox.length() == 0` so unstashed messages are processed in the new state ahead of later external messages.

## Added invariants

Added 4 invariants to `invariant` alongside the existing 5:
- `nextStateDataClearedAfterTransition`: after any transition, `nextStateData == NoData` (prevents memory leaks).
- `onTransitionSawPrevAndNextData`: right after `tickLast`, `transitionPrevData != transitionNextData` and `transitionNextData == stateData`.
- `unstashedDeliveredInNewState`: no unstashed message was ever delivered in the old state (`0`), expressed as `not(deliveredInOldState)`.
- `pendingUnstashedOnlyInNewState`: while undelivered unstashed messages remain, `state == 1`.

## Tests and negative controls

- 5 positive tests: `stopThenTickThenProcessTest`, `stayDoesNotNotifyTest`, `subscribeStoppedListenerTest`, `nextStateDataLifecycleTest`, and `stashAndUnstashAllOnTransitionTest` (with reachability witnesses for all 9 actions).
- 4 negative controls:
  1. `bugStayNotifiesTest` (existing: defect where `stay` emits a notification)
  2. `bugKeepsStoppedListenerTest` (existing: defect where a stopped listener stays registered)
  3. `bugNextStateDataLeakTest` (new: defect leaving `nextStateData` as `SomeData` after a transition, violating `nextStateDataClearedAfterTransition`)
  4. `bugUnstashInOldStateTest` (new: defect processing an unstashed message in old state `0`, violating `unstashedDeliveredInNewState`)

## Registration

- Continues to use `quint-verify/fsm_transition.json` (existing, one file per entry) with no changes to `spec`, `main`, or `invariant`.
- Nothing is added to `ledger/mbt-targets/`. Although the #1546 acceptance criteria mention registering in `ledger/mbt-targets/`, the 2026-12-07 scope decision for this work restricts `ledger/mbt-targets/` additions here to `bug-<N>.json` when replay uncovers a bug. Replay in this PR found no bugs. `test-1539.json` predates that decision.

## Review and MBT connection (claude / claude-opus-5-5)

- **Non-vacuity.** Of the added invariants, `nextStateDataClearedAfterTransition` and `unstashedDeliveredInNewState` always hold on valid actions and fail only on the buggy actions (`tickBugLeaksNextData`, `unstashBugOldState`). In addition to the negative-control runs in `quint test`, Rust replay also rejects mutants that swap `tick` and `unstashAndGoto` for those two buggy actions (below).
- **Mapping to production functions.** Fraktor's `Fsm` passes the next state data as an argument to `on_transition_with_data` and does not retain it after the transition. `ActorContext::stash` and `unstash_all` prepend stashed messages to the mailbox.
- **Spec fix (#1546 review).** Replay delivers unstashed messages one by one with `run_one`, and processes listener stop notices with `run_until_idle`. If a notice and an unstashed message were pending at the same time, processing the notice would also deliver the unstashed message. The model therefore excludes paths where both are pending together: while unstashed messages are pending, `stopListener` and `subscribe` to a stopped listener are disabled; while a notice is pending, `unstashAndGoto` is disabled. Upstream processes the notice (a system message) ahead of unstashed messages, so excluding this interleaving does not contradict upstream order.
- **Subscribe and unsubscribe ordering (PR #1718 review).** Upstream `SubscribeTransitionCallBack` and `UnsubscribeTransitionCallBack` are ordinary messages handled by the FSM (`FSM.scala:834-848`), so they run after prepended unstashed messages. Earlier versions allowed `subscribe` and `unsubscribe` for live listeners while unstashed messages were pending. They are now guarded by an empty `mailbox` just like `tick`, `stay`, and `stashWork`, and this requirement is noted above.
- **Observing reprocessing in the old state (PR #1718 review).** Earlier replay only stashed `Work` received in state 0 without recording it, so the Rust-side "processed in old state" flag was always false and the `unstash-in-old-state` mutant was rejected only by comparing against the model's directly set boolean. `Work` now carries a sequence number per send; receiving an already-stashed `Work` again in state 0 records old-state reprocessing, while the first stash does not. Testing with a machine where `"go"` calls `unstash_all` without changing state confirmed that positive replay fails.
- **Verification size.** Apalache took about 9 seconds at 5 steps and about 18 seconds at 8 steps, below half of the 60-second and 90-second limits in `quint-verify/fsm_transition.json`. Under `quint-connect` randomized simulation (seed `0x194`, 200 traces x 30 steps), `stashWork` appeared in 195 traces, `unstashAndGoto` in 118 traces, and `deliverUnstashed` in 69 traces.

### Rust replay

Extended the existing `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition_mbt_test.rs` (`quint-connect`). The machine stores its data in `Arc<i32>` and swaps to the other value on transition. `Work(n)` stashes and stays in state 0, and records the sequence number and state when received in state 1. `"go"` calls `unstash_all` and moves to state 1. Replay compares:

- the previous and next data last seen by `on_transition_with_data`
- whether the next data remains retained after the transition (whether any strong reference to the next data exists besides the machine's current data)
- the sequence of unstashed messages received in state 1
- whether any stashed message was received in state 0

Added 2 mutants to the existing 2:

- `next-state-data-leaks` (replaces `tick` with `tickBugLeaksNextData`)
- `unstash-in-old-state` (replaces `unstashAndGoto` with `unstashBugOldState`)

Registered in `mbt-replays/fsm-transition.json` and `fsm-transition-mutants.json` (`quint-connect` MBT in the CI `quint` job).
