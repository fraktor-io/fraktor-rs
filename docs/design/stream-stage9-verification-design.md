# Stream stage 9 verification design: forward spec chain, clean-room Quint, MBT, and Lean 4 handoff contract (#1898)

English | [日本語](./stream-stage9-verification-design.ja.md)

- **Target issue**: `#1898` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 9)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 9A (6-domain forward spec chain, 6 clean-room Quint specs, `quint-verify/*.json`, `mbt-replays/stream-*.json`) to stage 9B and later stages (implementation, Lean 4 proofs, MBT, and Pekko spec ports).
- **Out-of-Lean scope (stage 9A)**: Strict Category 3. Stage 9A contains only specs, design documents, and Quint definitions, with no production Rust code. Lean 4 proofs for the pure decisions in §4 are added in stage 9B and later implementation PRs alongside extraction into `fraktor-stream-kernel-domain`.

---

## 1. 6-domain split and 9 specs (100% assigned)

| # | Domain | `domain_code` | `.qnt` (`crates/fraktor-stream-kernel/specs/`) | `mbt-replays/` | Upstream specs | Static cases |
|---:|---|---|---|---|---|---:|
| 1 | `actor_ref_source` | `SAS` | `actor_ref_source.qnt` | `stream-actor-ref-source.json` | `ActorRefSourceSpec` | 18 |
| 2 | `actor_ref_backpressure_source` | `SAP` | `actor_ref_backpressure_source.qnt` | `stream-actor-ref-backpressure-source.json` | `ActorRefBackpressureSourceSpec` | 5 |
| 3 | `actor_ref_sink` | `SAK` | `actor_ref_sink.qnt` | `stream-actor-ref-sink.json` | `ActorRefSinkSpec`, `ActorRefBackpressureSinkSpec` | 13 |
| 4 | `ask_watch` | `SAW` | `ask_watch.qnt` | `stream-ask-watch.json` | `FlowAskSpec`, `FlowWatchSpec` | 14 |
| 5 | `stage_actor_ref` | `SSA` | `stage_actor_ref.qnt` | `stream-stage-actor-ref.json` | `StageActorRefSpec` | 11 |
| 6 | `stream_log` | `SLG` | `stream_log.qnt` | `stream-log.json` | `FlowLogSpec`, `FlowLogWithMarkerSpec` | 20 |
| - | **Total** | - | **6 `.qnt` files** | **6 entries (`selection_tracking_issue: 1898`)** | **9** | **81** |

- Static case counts are extracted from upstream by `requirements_trace.py snapshot`. Under `requirements_trace.py check --all`, all 6 domains report 81 linked, 0 excluded, 0 in other domains, and 0 gaps.
- `ledger/nodes.yaml` lists `test_cases_approx: 8` for `StageActorRefSpec`, whereas upstream v2.0.0 contains 11 cases. Recounting the ledger belongs to `#1846`, and this PR does not touch the ledger.
- In `FlowLogSpec` and `FlowLogWithMarkerSpec`, 4 cases across `scaladsl` and `javadsl` share the name `debug each element`, so name-based tracing collapses them into one row. Excluding `javadsl` is pending an owner decision (listed under non-goals of issue `#1898`), so this PR links them without deciding exclusion.
- Domains are partitioned as one stage implementation (or stage pair) per `.qnt` file. `Source.actorRef` and its backpressured variant are split because their state differs (a buffer vs. a single pending element). The two sinks share `postStop` termination notification, so they are grouped into one domain. `ask` is a composition of `watch` and `mapAsync` (`Flow.scala:1517-1535`), so they are grouped into one domain.

---

## 2. Incorporating the 3 Rust-specific abnormal transition aspects (owner-approved 2026-12-10)

| `.qnt` | (1) `in-flight` / `deferred` between `pop` and completion | (2) Unexecuted `Drop` after enqueue (`stop` / `cancel`) | (3) Callback reentrancy |
|---|---|---|---|
| `actor_ref_source` | Splits `popMailbox` and `handleCurrent`, holding `current` as in-progress | `stopStage` discards `mailbox` and `current` and unregisters `refRegistered` (`stopReleasesRefAndQueuedWork`) | `reentrantPull` entering during a push (`pushInProgress`) does not emit the same element twice. `tryPush` dequeues before pushing; pushing before dequeuing causes duplicate emission on reentrancy (`bugPushBeforeDequeue` -> `bugDoublePushOnReentrantPullTest`) |
| `actor_ref_backpressure_source` | Pending element `pending` and in-progress element `current` | Cancellation drops `pending` without sending an ack (`bugAckDroppedPendingOnCancel`) | Sender's next `tell` reenters via `reentrantTell` while an ack is in flight (`ackInFlight`). Clearing `pending` before sending the ack allows acceptance; clearing after the ack fails the reentrant element with Overrun (`bugAckBeforeClearingPending` -> `reentrantTell`) |
| `actor_ref_sink` | Ack and `Terminated` queued in the stage actor's `stageQueue` (delayed notifications) | Abrupt stop discards `stageQueue` and the input buffer, and `postStop` sends failure once (`bugSilentAbruptStop`) | `completeStage` inside `finish()` calls `postStop` synchronously, so the completion flag is set first (`bugCompleteStageBeforeSignalFlag`) |
| `ask_watch` | Pending reply slot (`PENDING`) and queued `Terminated` (`terminationQueued`) | Cancellation and failure discard slots and suppress late replies (`lateReply`, `bugEmitLateReplyAfterCancel`) | A reply callback never overtakes an incomplete head slot (`bugEmitCompletedReplyOutOfOrder`). Continuation after skipping a failure under `Resume` runs inside the same callback. While `continuing` is true, stage handler transitions (`reply`, `requestDemand`, `upstreamPush`, `upstreamFinish`, `handleTermination`, `cancelDownstream`) are disabled. External termination injection (`targetTerminates`) remains enabled, but handling it (`handleTermination`) waits until the continuation finishes |
| `stage_actor_ref` | `current` popped by the drain loop and rechecking when returning to `IDLE` (`bugIdleWithoutRecheck`) | Stage stop discards the queue and `current`, and routes post-stop `tell` to dead letters (`bugHandleQueuedAfterStop`) | `getStageActor` inside a handler returns the same ref (`bugNewRefOnReentrantGetStageActor`), and self-`tell` is not processed in a nested call (`bugSynchronousSelfTell`) |
| `stream_log` | Elements pulled from upstream are not logged until `onPush` | Cancellation does not log pulled elements, and nothing is logged after stop (`bugRecordAfterCancel`) | Completion inside `onUpstreamFinish` does not reenter `onDownstreamFinish` and log twice (`bugReentrantDownstreamFinishRecord`) |

---

## 3. Reuse of existing assets and deduplication

1. **Reusing `FunctionRef`**: Upstream `Source.actorRef` and `StageActor` register a `FunctionRef` via `ActorCell.addFunctionRef` as the stage's `ActorRef` (`ActorRefSource.scala:73-88`, `GraphStage.scala:255-271`). Because `fraktor-actor-kernel` already provides `kernel::actor::FunctionRef`, the stream crate does not introduce a duplicate type.
2. **Reusing `ask`**: Reply waiting in `Flow.ask` corresponds to the `Future` from `pattern.ask` (`AskSupport.scala:615-625`). In `fraktor-actor-kernel`, `kernel::pattern::AskFuture` returns the reply `Message` unchanged (`ask_future.rs:85-91`), while `StatusAskFuture` reads replies only as `StatusReply` and maps anything else to `StatusAskError::UnexpectedReply` (`status_ask_future.rs:22-26`). Neither unwraps classic `Status.Success` and `Status.Failure`. Therefore, `Flow.ask` consumes the `AskFuture` reply and performs `Status.Success` unwrapping and `Status.Failure` conversion itself (`AskSupport.scala:622-623`; `ask_reply` decision in §4). Because `crates/fraktor-actor/specs/ask_pipe_timeout.qnt` covers ask timeouts and late replies, `ask_watch.qnt` abstracts replies to five values: `PENDING`, success, failure, timeout, and type mismatch.
3. **Reusing `DeathWatch`**: Delivery of `Terminated` for `watch` is covered by `crates/fraktor-actor/specs/death_watch.qnt` on the actor side. Stage 9 `.qnt` specs model only what happens after delivery to the stage actor (forwarding only while watching, delivering at most once, and stopping).
4. **Reusing `mapAsync`**: Stage 6 `async_callback_map.qnt` covers `MapAsync` parallelism and ordering. `ask_watch.qnt` narrows to 2 slots (`parallelism = 2`) and models ask-specific behavior: immediate failure under `Stop` supervision, type checking, and renaming to `ask()`.

---

## 4. Handoff targets for `fraktor-stream-kernel-domain` and Lean 4 (`sorry 0`)

Stage 9B and later implementation PRs extract the pure decision logic below into `fraktor-stream-kernel-domain` and prove the corresponding Lean 4 theorems in the same PR (tracked under `#1898`). Although the body of issue `#1898` originally listed no Lean targets, under the 2026-12-08 owner policy (pure decisions, value objects, and state transition rules go into Lean 4), this design proposes the following 9 modules for Lean 4 verification.

| Proposed module | Source `.qnt` decisions | Proposed theorems |
|---|---|---|
| `actor_ref_overflow` | `onElement`, `onOverflow`, `tryPush` in `actor_ref_source.qnt` | Post-decision buffer length is at most `maxBuffer`. When an element arrives at a full buffer, `Fail` and `Backpressure` fail the stage without adding the new element to the buffer or output and without dropping existing elements. No new elements are accepted while `completing`. `maxBuffer = 0` accepts no elements |
| `completion_matcher` | `onMessage` in `actor_ref_source.qnt` and `actor_ref_backpressure_source.qnt` | A message matching `failureMatcher` never triggers completion. `Draining` does not complete until the buffer (or pending slot) is empty |
| `ack_gate` | `onMessage`, `tryPush` in `actor_ref_backpressure_source.qnt` | An element arriving while `pending` is occupied fails with Overrun. The ack count equals the emitted element count |
| `backpressure_sink_buffer` | `isValidInputBuffer`, `onPush`, `onAck`, `onUpstreamFinish` in `actor_ref_sink.qnt` | Input buffer size is at least 1. Sent count is at most ack count. An ack when full triggers a pull. Completion occurs only when the buffer is empty |
| `terminal_signal` | `stopStage`, `finish` in `actor_ref_sink.qnt` | Every path (completion, failure, abrupt stop) sends the terminal notification exactly once |
| `ask_reply` | `isFailureReply`, `causeOf`, `pushHeadOnce` in `ask_watch.qnt` | Classifies `Status.Success` as payload, `Status.Failure` as failure, and wrong type as `ClassCastException`. `Stop` never skips. Does not emit while the head slot is incomplete |
| `watched_terminated_name` | `handleTermination` in `ask_watch.qnt` | A watch failure inside `ask` reports the `ask()` stage name |
| `log_levels` | `isEnabled`, `levelFor`, `failureForm`, `DEFAULT_LOG_LEVELS` in `stream_log.qnt` | `Off` never logs. Only the `Error` level attaches the cause exception. `extract` is evaluated only when element logging is enabled |
| `stage_actor_dispatch` | `enqueue`, `drainHandle`, `handle` in `stage_actor_ref.qnt` | `STOPPED` is absorbing. Never transitions to `IDLE` while the queue is non-empty. `Terminated` is delivered only while watching and clears the watch |

### Out-of-Lean boundaries under the strict 4-category policy

| Target | Category | Alternative verification |
|---|---|---|
| `FunctionRef` registration and removal, attachment to `ActorCell` | Category 1 (concurrency and actor runtime) | Stop invariants in `actor_ref_source.qnt` and `stage_actor_ref.qnt`, plus stage 9B MBT and Rust tests |
| `LazyDispatch` MPSC queue and `IDLE`/`SCHEDULED` CAS election | Category 1 (concurrency) | `idleOnlyWithEmptyQueue` in `stage_actor_ref.qnt` and MBT. The pure CAS transition rule itself is proved in Lean as `stage_actor_dispatch` |
| `DeathWatch` delivery and ask timeout scheduling | Category 1 (scheduler and concurrency) | `death_watch.qnt` and `ask_pipe_timeout.qnt` (actor side) plus `ask_watch.qnt` |
| `LoggingAdapter` output, log message formatting, and logger name strings | Category 2 (I/O and external environment) | Log record types in `stream_log.qnt` and stage 9B Rust tests (`GAP-SLG-002`) |
| `ActorRef` path names, supervisor startup races, and `StageActor` parent vs. interpreter placement | Categories 1 and 2 (runtime wiring) | Stage 9B Rust tests (`GAP-SAS-002`, `GAP-SSA-002`) |

---

## 5. Phased PR handoff order (stage 9A -> stage 9B and later)

Following `docs/design/stream-port-plan.md` §4.6, once an implementation PR's MBT replay is selected by CI, the same PR removes `selection_tracking_issue` from the corresponding `mbt-replays/stream-*.json`. Negative control runs (`negative_control_runs`) are bound in the same PR to Rust negative controls that verify replay rejects mutated versions.

1. **Stage 9A (scope of this design)**: 6-domain spec chain (`specs/requirements/<domain>/`), 6 `.qnt` files, 6 `quint-verify/*.json` files, and 6 `mbt-replays/stream-*.json` files (`selection_tracking_issue: 1898`). No production code.
2. **Stage 9B**: `StageActor` foundation (`getStageActor`, `become`, watch, `LazyDispatch`) and `SSA`, Lean 4 proofs for `domain::stage_actor_dispatch`, `SSA` MBT replay and negative controls, and removal of `selection_tracking_issue` in `mbt-replays/stream-stage-actor-ref.json`.
3. **Stage 9C (after 9B)**: `Source.actorRef` and its backpressured variant (`SAS`, `SAP`), Lean 4 proofs for `domain::actor_ref_overflow`, `completion_matcher`, and `ack_gate`, MBT replay and negative controls, and removal of both `selection_tracking_issue` entries.
4. **Stage 9D (after 9B; can run in parallel with 9C)**: `Sink.actorRef` and its backpressured variant (`SAK`), Lean 4 proofs for `domain::backpressure_sink_buffer` and `terminal_signal`, MBT replay and negative controls, and removal of `selection_tracking_issue`.
5. **Stage 9E (after 9B; can run in parallel)**: `watch` and `ask` (`SAW`), Lean 4 proofs for `domain::ask_reply` and `watched_terminated_name`, MBT replay and negative controls, and removal of `selection_tracking_issue`.
6. **Stage 9F (can run in parallel)**: `log` and `logWithMarker` (`SLG`), Lean 4 proofs for `domain::log_levels`, MBT replay and negative controls, removal of `selection_tracking_issue`, and confirmation that zero `selection_tracking_issue` entries remain and `#1898` is complete.

---

## 6. Stage 9A measured verification record (Apalache 48 s ceiling and negative control mutants)

All 6 specs were measured through the Spark entrypoint `heavy-queue-quint-verify` with `quint verify --max-steps=6 --invariant=invariant`, `--step=mutantStep`, and `--max-steps=8` used by Phase 2 of `check_pr.sh` (revision incorporating PR `#2388` review feedback, quint 0.35.0). Seconds are Apalache-reported times; wall-clock time adds roughly 15 seconds for Spark container startup. `quint test` counts include both positive runs and negative control runs, and each negative control run asserts that both its target invariant and `invariant` are violated. All 6 specs also passed `quint run --invariant=invariant --max-steps=20 --max-samples=10000` (matching CI) with zero violations.

| `.qnt` spec | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache mutant (`--step=mutantStep`) | `max_steps=8` (`full_max_steps`) | Violated invariant (checked in `quint test` negative control) and counterexample step (Apalache) |
|---|---:|---|---|---|---|
| `actor_ref_source.qnt` | 21 passing | `[ok]` 10.35s | `[violation]` 5.09s | `[ok]` 45.72s | `bugEnqueueBeyondMaxBuffer` violates `bufferWithinMaxBuffer` at State 1 |
| `actor_ref_backpressure_source.qnt` | 14 passing | `[ok]` 6.92s | `[violation]` 4.83s | `[ok]` 20.41s | `bugAckWithoutPush` violates `ackExactlyOncePerEmittedElement` at State 4 |
| `actor_ref_sink.qnt` | 18 passing | `[ok]` 8.67s | `[violation]` 5.07s | `[ok]` 21.89s | `bugCompleteStageBeforeSignalFlag` violates `atMostOneTerminalSignal` at State 1 |
| `ask_watch.qnt` | 19 passing | `[ok]` 32.34s (remeasured 35.84s) | `[violation]` 7.76s | Excluded (`full_max_steps: 6`) | `bugExceedParallelism` violates `inFlightWithinParallelism` at State 3 |
| `stage_actor_ref.qnt` | 21 passing | `[ok]` 7.52s | `[violation]` 6.20s | `[ok]` 10.44s | `bugPoisonPillStopsStage` violates `poisonPillAndKillNeverStopStage` at State 1 |
| `stream_log.qnt` | 16 passing | `[ok]` 8.03s | `[violation]` 4.96s | `[ok]` 14.88s | `bugReentrantDownstreamFinishRecord` violates `atMostOneTerminationRecord` at State 1 |

- The first draft of `ask_watch.qnt` (storing pending replies in a list of records and unrolling `pushNextIfPossible` twice inside a single transition) exceeded 300s in Apalache. Replacing the list with two fixed slots and splitting continuation into a `pushReady` transition brought runtime down. After adding `continuing` per review feedback (disabling external transitions during continuation), runtime rose to 52s; lowering bound constants (`MAX_ELEM` and `MAX_REQUESTED` to 3, `MAX_LATE` to 1) and replacing the set of failed reply IDs with a boolean indicating whether a non-success reply was emitted brought it back to 32 to 36s.
- Because the initial version of `ask_watch` took 138.6s at `--max-steps=8` (exceeding `full_timeout_sec: 90`), `quint-verify/ask_watch.json` sets `full_max_steps` to 6.

---

## 7. Stage 9B implementation record (`StageActor` foundation, 2 `Source.actorRef` operators, 2 `Sink.actorRef` operators)

As a combined vertical slice covering 9B through 9D from §5, the 4 domains `SSA`, `SAS`, `SAP`, and `SAK` were implemented together (coordinator decision on 2026-12-11; `ask_watch` (`SAW`) and `stream_log` (`SLG`) remain for later stages, so this slice uses `Refs #1898`).

### 7.1 Structure

| Layer | Location | Contents |
|---|---|---|
| actor-kernel | `WeakActorSystem` in `fraktor-actor-kernel` | Five methods: `try_add_function_ref`, `remove_function_ref`, `function_ref_watch`, `function_ref_unwatch`, and `function_ref_is_watching`. Each dispatches to the executor of the system owning the parent ref (matching Pekko calling `cell.addFunctionRef` and `functionRef.watch` from the stage thread; `GraphStage.scala:255-306`, `ActorRefSource.scala:73-88`). Registration returns `None` when the parent has started terminating, either system is absent, or the parent is not a live cell (Section 7.3) |
| domain | `fraktor-stream-kernel-domain::actor_interop` | `StageActorDispatch` (`IDLE`/`SCHEDULED`/`STOPPED` election), `TerminatedRouting`, `ActorRefMessageClass`, `CompletionStrategyKind`, `DrainingCompletion` (`completion_matcher` in §4), `ActorRefElementDecision` (`actor_ref_overflow`), `AckGate` (`ack_gate`), `BackpressureSinkBuffer` (`backpressure_sink_buffer`), and `TerminalSignal` (`terminal_signal`). Lean proofs live in `tools/lean/StreamStage9` |
| kernel foundation | `kernel::stage` (`AsyncCallback<T>`, `StageAsync`, `AsyncInputQueue`) and `kernel::stage_actor` (`StreamSupervisor`, `StageActor`, `StageActorReceive`) | `getAsyncCallback`, `getStageActor` (`LazyDispatch`), and `getEagerStageActor`. Each stage actor is a `FunctionRef` on the cell of `StreamSupervisor` (`/system/StreamSupervisor-N`) |
| operators | `kernel::actor_interop` | `ActorRefSource`, `ActorRefBackpressureSource`, `ActorRefSink`, and `ActorRefBackpressureSink` |

### 7.2 Host-driven constraints

`GraphInterpreter` in fraktor is not hosted on an actor (same as timers in stage 6B-1). Inputs from stage actors and async callbacks are enqueued into `GraphInterpreter`'s `AsyncInputQueue` and drained by the host via `run_async_inputs`. An eager `tell` invokes `AsyncCallback<StageActorInput>`, and any `tell` arriving before startup moves into the FIFO during `beforePreStart`. For lazy dispatch, the first `tell` elects a drain and enqueues a drain input into the same FIFO. Lazy draining shares a single event budget up to the configured limit; pending port events are processed before the next `tell`, and remaining deliveries are appended to the tail of the FIFO once the interpreter becomes idle (`GraphStage.scala:222-249,394-475`). Test probes drive both the actor system (`run_until_idle`) and the interpreter. The `FunctionRef` closure runs on the sender's thread and only enqueues and elects without touching stage state.

- Inputs addressed to a stopped stage are discarded outside locks by `AsyncInputQueue::discard_stage` on stage termination (Rust-specific abnormal transition aspect 2).
- On stage termination (`afterPostStop`), the stage closes async callbacks, saves feedback results, unregisters the stage actor's `FunctionRef`, and then drops queued messages and behavior. `stage_actor_lifecycle_test.rs` verifies reentrant `tell` from `Drop` as well as unregistration and feedback when `Drop` panics.
- Two cases in `StageActorRefSpec` (`run non-eager stage actor messages` and `keep eagerly materialized stage actors attached`) check `stageActorParent == supervisor`. Because the interpreter is not an actor, `interpreter != supervisor` has no counterpart to compare against (left under `GAP-SSA-002`).

### 7.3 MBT (Option B) and spec ports

| `.qnt` | Positive replay | Negative control (mutated `.qnt` fixture) | Rejected step and field |
|---|---|---|---|
| `stage_actor_ref.qnt` (14 runs) | `stage_actor_ref_mbt_test.rs` | `deliver_unwatched_terminated` (delivers `Terminated` from an unwatched target to behavior) | `unwatchedTargetTerminatedIsDroppedTest` step 6 `replies` |
| `actor_ref_source.qnt` (13 runs) | `actor_ref_source_mbt_test.rs` | `keep_head_after_push` (pushes head without dequeuing) | `sequentialPullsPushEachElementOnceTest` step 8 `emitted`; observed `[1, 2]` vs. mutated expected `[1, 1]` |
| `actor_ref_backpressure_source.qnt` (10 runs) | `graph_interpreter_test.rs` | `push_without_ack` (pushes without sending ack), `ack_before_push` (sends ack before push on the second element only) | `emitAndAckEachElementTest` step 5 `acks`, `reentrantTellAfterAckIsAcceptedTest` step 6 `dispatchOrder` |
| `actor_ref_sink.qnt` (11 runs) | `actor_ref_sink_mbt_test.rs` | `other_counts_as_ack` (treats non-ack messages as ack), `require_same_ack_type` (drops numeric acks with matching value across types and configured user-type acks) | `otherMessagesIgnoredTest` step 4 `pulled`, `numericAcknowledgementComparesTheValueAcrossTypesTest` step 8 `sentData`, `selectedAckTypeMatchesConfiguredValueTest` step 11 `sentData` |

Direct ports in `crates/fraktor-stream-kernel/tests/` cover `ActorRefSourceSpec` 18/18, `ActorRefBackpressureSourceSpec` 5/5, `ActorRefSinkSpec` 3/3, `ActorRefBackpressureSinkSpec` 9/10, and `StageActorRefSpec` 9/11. Three owner-approved exclusions are recorded in `tests_not_counted` in `ledger/nodes.yaml`. Replacement tests verify that an input buffer attribute of 0 is rejected at creation time and that `StreamSupervisor` is the parent of `StageActor` in both eager and lazy modes.
