# Goal G0issue162: AbstractFSMActorTest and AbstractFSMWithStashActorTest

English | [日本語](issue-162-classic-fsm.ja.md)

Status: **green**. Candidate A was approved in the design review on 2026-11-25. Both upstream cases pass with 0 exclusions.

[Issue #162](https://github.com/fraktor-io/fraktor-rs/issues/162) and [Issue #163](https://github.com/fraktor-io/fraktor-rs/issues/163) are handled as a single porting unit because they share the same FSM foundation. The upstream sources are [AbstractFSMActorTest.java](https://github.com/apache/pekko/blob/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMActorTest.java) and [AbstractFSMWithStashActorTest.java](https://github.com/apache/pekko/blob/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMWithStashActorTest.java) from Pekko v1.7.1 (commit `9a54d1294c3ac7821bbed3c940769c3d5027d1ff`).

## Target Nodes

| id | Rust integration test | Upstream cases | Status |
|:---|:---|---:|:---|
| `actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMActorTest.java` | `crates/fraktor-actor/tests/abstract_fsm_actor_test.rs` | 1 | green (1/1/1) |
| `actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMWithStashActorTest.java` | `crates/fraktor-actor/tests/abstract_fsm_with_stash_actor_test.rs` | 1 | green (1/1/1) |

The two upstream cases are `canCreateFSM` and `canCreateFSMWithStash`, with 0 exclusions. All `needs` (`pekko-spec`, `expect-msg`, `test-probe`) are satisfied by G0b and G0c (`check_needs.py --goal G0issue162` reports needs closure OK).

## Comparison with the existing public API

The baseline commit is `c7ba2f783dc2451b70c826c9a91ee9a8839ff0be` on `origin/main`.

- `crates/` had no FSM or stash implementation (`grep -rli "fsm\|stash" crates` returned 0 hits).
- `Actor` is a trait, and behavior switching is handled by `ActorContext::change_behavior`, `push_behavior`, and `pop_behavior` (`BehaviorStack`). There were no state names, state data, or transition notifications.
- Mailboxes are not per-actor. There is one local queue per shard (`ShardQueue`) that only appends to the tail. Pekko's `unstashAll` prepends messages to the front of the mailbox (`DequeBasedMessageQueue.enqueueFirst`), which had no equivalent.
- `ActorContext` did not hold the message currently being processed. Pekko's `stash()` takes no arguments and stashes the current message.

Existing types could not satisfy the upstream runtime contract. This required a new public API (FSM types, state transition values, and stash operations) and an internal executor change (prepending to the front of the queue). Because there is no single 1:1 mapping from the Java API, design approval was obtained before finalizing production changes (see "Decision record" below).

## Test-first and red evidence

The tests were written against the proposed API (Candidate A below) and placed before any production code. They start real actors via `ActorSystem::actor_of` and observe them through `TestProbe`. No test-only FSM implementation was created.

| Test | Upstream case | Observed contract |
|:---|:---|:---|
| `can_create_fsm` | `canCreateFSM` | Immediately after startup, `Transitioning from start to start.` reaches the probe; after `next` is delivered, `Transitioning from start to next.` reaches the probe |
| `can_create_fsm_with_stash` | `canCreateFSMWithStash` | `work` and `go` are delivered in order. The `start` state stashes `work`, and `go` calls `unstashAll` and moves to `next`. The `next` state receives `work` and forwards it to the probe |

Red confirmation (test commit SHA `80f1ca97e8e117d3ec104713def914d3449d1b27`, production code unchanged):

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test abstract_fsm_actor_test` | 101 | E0432 (`kernel::actor::Fsm` and `FsmState` do not exist). 0 tests run |
| `cargo test -p fraktor-actor --test abstract_fsm_with_stash_actor_test` | 101 | E0432 and 2 E0599 errors (`ActorContext::stash` and `unstash_all` do not exist). 0 tests run |

This is a compile-time red, not a runtime failure of an executed test, and not `already_green`.

## Decision record

On 2026-11-25, Candidate A was approved in the design review under the following conditions:

1. Preserve existing APIs and follow `kernel::actor` naming conventions for public names and module layout. Turning FSM into a trait is a separate decision.
2. `unstash_all` must prepend stashed messages to the front of the mailbox in their original order. Regression tests must verify ordering ahead of already queued normal messages, FIFO ordering within the stash, restart, stop, and existing paths.
3. Delivery to dead letters on stop should be implemented and verified in the same PR if the change is small.
4. Default to unbounded stash capacity. Record remaining areas such as capacity settings and timers as differences, and defer the corresponding upstream suites in the ledger. Do not add unapproved case exclusions or `do_not_port` entries.

### Candidates evaluated

### Candidate A (recommended): Value-constructed `Fsm` and stash on `ActorContext`

- `kernel::actor::Fsm<S, D>` implements `Actor`. Callers build it inside the `Props` factory using `start_with`, `when`, `on_transition`, and `initialize`. The factory corresponds to the upstream constructor body. State functions have type `FnMut(&mut ActorContext, &Message, &D) -> Option<FsmState<S, D>>`, and transition handlers have type `FnMut(&mut ActorContext, &S, &S)`. The initial `start -> start` notification from `initialize` runs in `pre_start`, the earliest point where the context is available.
- `kernel::actor::FsmState<S, D>` provides `goto`, `stay`, and `using`. `goto` notifies even for the same state, while `stay` does not notify (matching Pekko's `notifies`).
- `ActorContext::stash` and `ActorContext::unstash_all`: the executor stores a stash per actor. `unstash_all` prepends stashed messages to the front of the local queue in stashed order. On restart, it returns the stash before the old instance's `pre_restart` (`UnrestrictedStash.preRestart`). On stop, it sends each message to dead letters in stashed order with its original sender (implemented after approval; the pre-approval prototype discarded them).
- Existing public APIs are unchanged (additive only). `kernel` remains `no_std` (using only `alloc`).
- Prototype: commit `d131c29` on branch `j5ik2o/issue-162-163-classic-fsm-candidate` (+283/-1, 6 files), integrated into this branch after approval.

### Candidate B: Make `Fsm` a trait

Implement `trait FsmActor { type State; type Data; ... }` and return state functions from methods. This looks closer to Java subclassing, but it does not map 1:1 to upstream registration order (stacking `when` calls in a constructor). Java/Scala inheritance ABI is out of scope, so this brings no real benefit. It adds more types and has no prototype. Not recommended.

### Candidate C: Keep stash inside `Fsm` and re-send to self on `unstash_all`

This avoids executor changes. However, re-sent messages go to the tail of the mailbox and run after already queued messages. That breaks Pekko's prepend ordering. Although the two target cases would pass, it violates the upstream contract. Not recommended.

### Differences from upstream in Candidate A (left out of scope)

| Item | Pekko | Candidate A |
|:---|:---|:---|
| Unhandled events | Default `whenUnhandled` logs a warning and returns `stay` | Returns `stay` without logging |
| `goto` to an unknown state | `terminate` records `Failure`, logs it, and calls `onTermination`; the actor does not stop and keeps its state | Continues running without changing state or data (same as Pekko); no logging or `onTermination` |
| Stash on stop | Returns messages to the mailbox, and mailbox cleanup sends them to dead letters, which publishes `DeadLetter` to the event stream | Sends to dead letters with original senders in stashed order. Messages returned to the local queue by a stop hook or a failed restart replacement are also drained to dead letters on stop. The port's dead letters do not publish `DeadLetter` yet, so callers cannot observe them; discarding is not a guarantee |
| Envelopes remaining at the boundary for a stopped actor | Sent to dead letters during mailbox cleanup | Discarded on later delivery when the recipient is missing (only local queue messages are sent to dead letters) |
| Prepend scope | Front of the per-actor mailbox | Front of the shard's single local queue. Ordering for the same actor matches Pekko, though messages for other actors in the same shard are also overtaken (Pekko makes no cross-actor ordering promise) |
| `DeadLetter` recipient | Preserves the original recipient in `DeadLetter.recipient` | The dead letters handle receives only the sender and message |
| Stash capacity and mailbox requirements | Enforces `stash-capacity`, `StashOverflowException`, and `DequeBasedMessageQueueSemantics` | Unbounded by default; no requirement checks |
| Stashing the same message twice | Throws `IllegalStateException` if the current delivery matches the last stashed entry. Re-stashing the same delivery after `unstashAll` is allowed | Panics under the same condition. Re-stashing after `unstash_all` is allowed, matching Pekko |
| Unstashing multiple `Terminated` messages for the same watched target | `terminatedQueued` holds one entry per target, so only the first processed one is delivered | Same (shares one queued notification record per target) |
| Timers, state timeouts, transition subscriptions | Supported | Not implemented (unused by the two target upstream cases) |

### Impact and rollback

- Impact: adds `Fsm`, `FsmState`, `ActorContext::stash`, and `ActorContext::unstash_all` to the public API. The executor gains a per-actor stash table, local queue prepending, and dead-letter draining on stop. Existing APIs are unchanged and all existing tests pass.
- Rollback: because the change is additive only, reverting the production commits restores the prior state. Reset the two ledger nodes back to `red`.

### Deferred upstream suites

FSM and stash features unused by these two cases belong to the following ledger nodes. All remain `unported` with `triage: pending` and no goal tag (tags are added at issuance). No exclusions or `do_not_port` entries were created.

| Ledger node | Scope covered |
|:---|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala` | `whenUnhandled`, `onTermination`, `goto` to an unknown state, logging |
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala` | Timers and state timeouts |
| `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTransitionSpec.scala` | Transition subscriptions (`SubscribeTransitionCallBack`) |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithStashSpec.scala` | General stash behavior (Scala `Stash` trait) |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithBoundedStashSpec.scala` | `stash-capacity` and `StashOverflowException` |
| `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSupressionSpec.scala`, `DeadLetterSuspensionSpec.scala` | Publishing `DeadLetter` to the event stream |

Publishing `DeadLetter` is missing across all dead letters, not only stashes on stop, and is already tracked by the two nodes above. No duplicate issue was opened.

## Implementation

| File | Description |
|:---|:---|
| `crates/fraktor-actor/src/kernel/actor/fsm.rs` | `Fsm<S, D>`. Implements `Actor`, sends the initial transition in `pre_start`, and tries state functions for the current state in registration order in `receive` |
| `crates/fraktor-actor/src/kernel/actor/fsm_state.rs` | `FsmState<S, D>` (`goto`, `stay`, `using`) |
| `crates/fraktor-actor/src/kernel/actor/actor_context.rs` | Holds the current message being processed and exposes `stash` and `unstash_all` |
| `crates/fraktor-actor/src/kernel/executor/executor_value.rs` | Per-actor stash table and delivery sequence number. Returns the stash before restart and re-queues `Terminated` as per-target notification records. On stop, drains the stash and remaining local-queue entries to dead letters; clears stashes on system termination |
| `crates/fraktor-actor/src/kernel/executor/shard_queue.rs` | `prepend_locally` (prepends to the local queue while preserving order) and `take_addressed_to` (drains envelopes addressed to a stopped actor in order) |

## Regression tests (non-upstream, excluded from ledger counts)

| Test | What it verifies |
|:---|:---|
| `context_stash_test::unstash_all_puts_the_stash_ahead_of_messages_waiting_at_the_boundary` | Stashed `a` and `b` arrive before `c` waiting at the boundary from an external sender |
| `context_stash_test::unstash_all_puts_the_stash_ahead_of_messages_in_the_local_queue` | Stashed `a` and `b` arrive before `c` and `d` waiting in the local queue from a same-shard actor |
| `context_stash_test::unstash_all_keeps_the_stash_first_in_first_out_across_rounds` | Five stashed messages arrive in stashed order |
| `context_stash_test::a_restart_returns_the_stash_to_the_new_instance_before_later_messages` | After a failure restart, the new instance receives `a` and `b` before `c` |
| `context_stash_test::a_stop_releases_the_stash_and_a_new_actor_does_not_inherit_it` | Confirms stashing via `ping`/`pong` before stopping; stopping drops the stashed payload and a new actor with the same recipe does not receive it |
| `context_stash_test::terminating_the_system_releases_the_stash_while_the_system_is_held` | Calling `terminate` while holding the system value releases stashed payloads |
| `context_stash_test::an_unstashed_terminated_is_received_again` | A stashed and unstashed `Terminated` message is received again (the `ActorWithStashSpec` "re-receive unstashed Terminated messages" runtime contract; the node itself remains unported) |
| `context_stash_test::an_unwatch_after_unstash_all_cancels_the_unstashed_terminated` | Calling `unwatch` right after `unstash_all` cancels the returned `Terminated` (because Pekko's `enqueueFirst` re-queues it as a notification via `terminatedQueuedFor`) |
| `context_stash_test::two_stashed_terminated_for_one_target_are_received_again_once` | Stashing and unstashing two `Terminated` messages for the same target delivers only one |
| `context_stash_test::stashed_terminated_for_different_targets_are_each_received_again_once` | Unstashing two `Terminated` messages for each of two targets delivers one per target |
| `context_stash_test::a_delivery_may_stash_again_after_unstash_all` | `stash -> unstash_all -> stash -> unstash_all` within the same delivery succeeds and re-delivers the message twice (matching Pekko Java runtime behavior) |
| `context_stash_test::a_stash_returned_by_the_stop_hook_is_released_by_the_stop` | A payload unstashed in a stop hook is released when the actor stops |
| `fsm_test::stay_using_replaces_the_data_silently_and_goto_the_same_state_notifies` | `stay().using` replaces data without notifying, while `goto` to the same state notifies |
| `fsm_test::a_goto_into_an_unknown_state_keeps_the_machine_running_in_its_state` | The actor keeps running after `goto` to an unknown state and notifies `start->next` on `next` |
| `executor_value::tests::a_stopped_actor_sends_its_stash_to_dead_letters_with_the_original_senders_in_order` | On stop, the stash reaches dead letters in stashed order with original senders (observed with a recording dead-letters handle) |
| `executor_value::tests::a_stash_returned_by_the_stop_hook_reaches_dead_letters_and_other_actors_keep_their_queue` | A stash returned by a stop hook reaches dead letters on stop while messages queued for other actors remain intact |
| `executor_value::tests::a_stash_returned_by_a_restart_whose_replacement_fails_reaches_dead_letters` | When restart returns the stash and replacement creation fails, the returned messages reach dead letters |
| `executor_value::tests::stashing_the_newest_stashed_delivery_again_is_refused_and_another_delivery_is_not` | Re-stashing the same delivery as the tail of the stash is refused, while a different delivery or re-stashing after `unstash_all` is accepted |

## Final verification

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test abstract_fsm_actor_test --test abstract_fsm_with_stash_actor_test` | 0 | 1 passed each, 0 failed (2 upstream cases) |
| `cargo test -p fraktor-actor --test context_stash_test --test fsm_test` | 0 | 12 passed and 2 passed, 0 failed |
| `cargo test --workspace` | 0 | 848 passed, 0 failed, 0 ignored (75 test results) |
| `cargo check -p fraktor-actor --lib --no-default-features` | 0 | Passed (kernel additions use only `alloc` and `core`) |
| `git diff --check` | 0 | No issues |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 | No warnings |
| `cargo fmt --check` | 0 | No diff |
| syn-check (per `crates/*`, Release/locked, matching CI) | 0 | fraktor-actor 256 files, fraktor-testkit 46 files, 0 violations, 0 parse failures |
| `npm run check:aislop` | 0 | Matches accepted baseline |
| `verify_green.py --crate fraktor-actor` | 0 | `all_pass: true` |
| 5 CI Python test suites (`goal_complete_gate_test.py`, etc.) | 0 | All passed |

Negative controls (introduced temporarily one by one and reverted each time; excluded from the final diff):

| Mutation | Result |
|:---|:---|
| Skip calling transition handlers | `can_create_fsm` failed at `test_kit_base.rs:166` (exit 101) |
| Skip the initial transition in `initialize` | `can_create_fsm` failed at `test_kit_base.rs:166` |
| Drop the stash in `unstash_all` | `can_create_fsm_with_stash` failed at `test_kit_base.rs:156` |
| Do not change state on `goto` | `can_create_fsm_with_stash` failed at `test_kit_base.rs:156` |
| Append instead of prepend in `prepend_locally` | `unstash_all_puts_the_stash_ahead_of_messages_in_the_local_queue` failed |
| Reverse order in `prepend_locally` | 4 ordering tests failed |
| Re-send to self in `unstash_all` (Candidate C) | 3 tests failed (boundary, local queue, restart) |
| Skip returning stash before restart | `a_restart_returns_the_stash_to_the_new_instance_before_later_messages` failed |
| Discard stash on stop | `a_stopped_actor_sends_its_stash_to_dead_letters_with_the_original_senders_in_order` failed |
| Keep stash on stop | `a_stop_releases_the_stash_and_a_new_actor_does_not_inherit_it` failed |
| Do not clear stashes in `stop_all` | `terminating_the_system_releases_the_stash_while_the_system_is_held` failed |
| Do not re-queue `Terminated` as a notification in `unstash_all` | `an_unwatch_after_unstash_all_cancels_the_unstashed_terminated` failed |
| Do not send local-queue messages to dead letters on stop | 2 unit tests (stop hook and failed restart replacement) and `a_stash_returned_by_the_stop_hook_is_released_by_the_stop` failed |
| Do not share queued notification records per target | Both single-target and two-target `Terminated` tests failed |
| Refuse re-stashing by taking the current message (pre-fix) | `a_delivery_may_stash_again_after_unstash_all` failed |
| Do not refuse re-stashing the same delivery as the stash tail | `stashing_the_newest_stashed_delivery_again_is_refused_and_another_delivery_is_not` failed |
| Stop the actor on `goto` to an unknown state (pre-fix) | `a_goto_into_an_unknown_state_keeps_the_machine_running_in_its_state` failed |

## Verification of G0 and target goal

| Command | Result |
|:---|:---|
| `rollup.py --goal G0issue162` | Both nodes green, complete (all nodes green or `do_not_port`) |
| `check_needs.py --goal G0issue162` | needs closure OK |
| `rollup.py --goal G0a` through `G0f` | Each goal complete (all nodes green or `do_not_port`) |
| `check_needs.py --goal G0a` through `G0f` | Each goal needs closure OK |

## PR #164 review responses (Fix 1)

Base HEAD: `d64980157d2b90ce70bfa145e97018920b024e6e`.

| Finding | Classification | Resolution |
|:---|:---|:---|
| `terminate` (`stop_all`) does not release executor stashes (duplicated across Devin, Codex, Cursor, and CodeRabbit) | Fix | Cleared `stashes` in `stop_all`. Added regression test `terminating_the_system_releases_the_stash_while_the_system_is_held` first, which failed before the fix. Individual stop dead-letter draining is unchanged |
| Stop test stops before stashing occurs (Devin) | Fix | Verified stashing via `ping`/`pong` before stopping, and verified payload release. Fails under the mutation that retains stashes on stop |
| Stashed `Terminated` is not cancelled by `unwatch` (Devin) | Fix | Pekko's `UnrestrictedStash.enqueueFirst` re-queues `Terminated` via `terminatedQueuedFor` so subsequent `unwatch` cancels it. Updated `unstash_all` to re-queue it as a DeathWatch notification. Aligns with existing `unwatch` cancellation without adding public API |

## PR #164 independent review responses (Fix 2)

Base HEAD: `e3af16b89e3ea459d931706e0d507114740aedc2`. Findings from the section 2.6 independent review (OpenAI Codex, changes requested):

| Finding | Classification | Resolution |
|:---|:---|:---|
| Stash unstashed in a stop hook does not reach dead letters; same for stash returned by a restart whose replacement fails | Fix | On stop, after sending the stash table to dead letters, drain envelopes addressed to the stopped actor from the local queue and send them to dead letters in order (matching Pekko mailbox cleanup). Other actors' envelopes and existing stop contracts are unchanged. Verified with 2 unit tests and 1 integration test |
| Unstashing multiple `Terminated` messages for the same watched target re-delivers all of them | Fix | Because Pekko's `terminatedQueued` holds one entry per target, `unstash_all` now shares any already-queued notification record for the same watcher and target so only the first processed one is delivered. Existing single re-delivery and `unwatch` regressions pass |
| Re-stashing the same delivery differs from Pekko and rustdoc is inaccurate | Fix | Pekko compares the current delivery against the tail of the stash. Added a delivery sequence number for the same check. Re-stashing after `unstash_all` succeeds. Public API shape is unchanged |
| Description of `goto` to an unknown state (discovered during review verification) | Fix | Pekko's `makeTransition` records failure via `terminate` without stopping the actor. Updated the port to keep the actor running with unchanged state and corrected the differences table |
| `git diff --check` detected a trailing blank line in the goal document | Fix | Removed the trailing blank line |

## Verification against Pekko v2.0.0 (added 2026-11-25)

Re-verified after switching the baseline to Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`). Because v1.7.1 is not an ancestor of v2.0.0, both lineages were compared from their common ancestor `0ca804c7af`. The body above preserves the v1.7.1 record; this section records only the v2.0.0 status and conclusions. The ledger `verified_against` field was updated to v2.0.0 (batch 3, `docs/baseline/pekko-v2.0.0-migration/batch-3.md`; nodes handled in batches 1 and 2 are recorded in their respective files).

- The test changes are JUnit 5 migration and Java syntax updates only; the observations for both cases are unchanged. The check is recorded in `docs/baseline/pekko-v2.0.0-migration/batch-1.md`.
- Requirements for deferred suites: in `63d22b60fe` (#3096), FSM now watches listeners registered via `SubscribeTransitionCallBack` and `Listen` using `watchWith` and automatically unregisters them on termination (logging a warning without auto-unwatching if already watched). Porting `FSMTransitionSpec` must observe this behavior. Commit `2323878ae1` removed deprecated `setTimer`, so `FSMTimingSpec` must be recounted against v2.0.0 before porting.
- All previously recorded differences (unhandled events, `goto` to an unknown state, stash on stop, prepend scope, `DeadLetter` recipient, stash capacity, re-stashing the same message, and re-queueing `Terminated`) remain in effect.
