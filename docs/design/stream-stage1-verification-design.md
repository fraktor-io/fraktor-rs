# Stream stage 1 formal verification design: forward spec chain, 1:1 MBT replay plan, and Lean 4 proof targets

English | [日本語](stream-stage1-verification-design.ja.md)

> **Issue numbers.** References written `legacy-N` are issue or pull request numbers from the tracker used before this repository was re-created on 2026-12-14. They do not resolve here and are kept only as labels.

- Target issue: legacy-2182 (sub-issue of parent legacy-1884, stream stage 1A)
- Pinned upstream baseline: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Reference plans: `docs/design/stream-port-plan.md`, `docs/design/stream-inventory-v2.0.0.md`

> **Temporarily deferred item (awaiting owner policy confirmation and approval)**
> The failure contract assuming panic capture via `ExecutionHost::catch` (user callback panic vs. `Result` return contract) remains open until the owner finalizes the policy. Stage 1A restricts its scope to abstract state transitions, pure domain decisions, boundary demand counts, and virtual publisher behavior that do not depend on that failure contract. No stream difference entries are added to `docs/pekko-differences.md` in this stage.

---

## 1. Forward specification chain and clean-room Quint specifications (4 specs)

Following the one-domain-per-`.qnt` rule in `tools/requirements-trace/requirements_trace.py` (`docs/design/stream-port-plan.md` §4.1), the 4 domains for stage 1 are laid out as follows.

| Domain (`specs/requirements/<domain>/`) | Code | Clean-room `.qnt` (stage 1A location: `crates/actor/bundle/specs/`, moved to `crates/stream/kernel/specs/` in stage 1B) | `quint-verify/*.json` | Primary upstream `file:line` |
|---|---|---|---|---|
| `port_protocol` | `SPP` | `port_protocol.qnt` | `quint-verify/port_protocol_contract.json` | `GraphInterpreter.scala:46-58,646-728,884-935`, `GraphStage.scala:735-752,872-893`, `SourceSpec.scala:56-64` |
| `stage_lifecycle` | `SSL` | `stage_lifecycle.qnt` (assumes no pending `Emitting`; deferring `GraphStage.scala:971-974,1241-1246` belongs to stage 2 legacy-1886) | `quint-verify/stage_lifecycle_contract.json` | `GraphStage.scala:904-975,1241-1246,1684-1690`, `GraphInterpreter.scala:60-61,752-781,825-868,900-916` |
| `virtual_publisher` | `SVP` | `virtual_publisher.qnt` | `quint-verify/virtual_publisher_contract.json` | `StreamLayout.scala:473-536`, `Sinks.scala:88-109`, `SourceSpec.scala:56-64,78-93` |
| `boundary_demand` | `SBD` | `boundary_demand.qnt` | `quint-verify/boundary_demand_contract.json` | `ActorGraphInterpreter.scala:153-325,426-607`, `ActorMaterializer.scala:259-265`, `StreamTestKitSpec.scala:31-209`, `TestPublisherSubscriberSpec.scala:30-85` |

---

## 2. 1:1 Rust MBT replay design for stage 1B

In stage 1B (the implementation sub-issue of legacy-1884), each of the 4 `.qnt` specs connects 1:1 to a Rust MBT replay test, `mbt-replays/<id>.json`, and `scripts/quint_fixtures/<name>.py`. Replay tests live in `crates/stream/kernel/tests/<qnt>_mbt_test.rs`. In-island replays step `GraphInterpreter::execute(event_limit)` directly without an actor runtime (`stream-port-plan.md` §4.3).

### 2.1 `port_protocol.qnt` -> `crates/stream/kernel/tests/quint_replays/port_protocol_mbt_test.rs`

- Replay registrations: `mbt-replays/stream-port-protocol.json` (named runs), `mbt-replays/stream-port-protocol-walks.json` (random walks), and `mbt-replays/stream-port-protocol-mutants.json` (negative controls)
- Target Rust implementation: `fraktor-stream-kernel-domain::port_state` + `fraktor-stream-kernel::kernel::interpreter::GraphInterpreter`

| Quint `run` | Kind | Stage 1B Rust replay test function | Verification scope / broken mode (negative control) |
|---|---|---|---|
| `singleElementPullPushCompleteTest` | Positive witness | `port_protocol_runs_replay_on_interpreter` | State transition match for `pull` -> `deliverPull` -> `push` -> `complete` -> `deliverPush` -> `deliverComplete` |
| `failAfterPendingPushDeliversElementFirstTest` | Positive witness | `port_protocol_runs_replay_on_interpreter` | Ordering where `fail` with a pending `push` delivers the element before the failure signal |
| `cancelBeforePushDeliversCancelOnlyTest` | Positive witness | `port_protocol_runs_replay_on_interpreter` | After `cancel`, only `onDownstreamFinish` is delivered and `onPush` is not |
| `ignoredPushUsesUpDemandTest` | Positive witness | `port_protocol_runs_replay_on_interpreter` | A `push` to a cancelled inlet is not delivered but uses up the demand of the outlet |
| `cancelDiscardsElementOfOpenUpstreamTest` | Positive witness | `port_protocol_runs_replay_on_interpreter` | `cancel` while the upstream is open discards the ungrabbed element |
| `cancelKeepsElementOfEndedUpstreamTest` | Positive witness | `port_protocol_runs_replay_on_interpreter` | `cancel` after the upstream ended keeps the delivered element for `grab` |
| `bugDoublePullTest` | Negative control | `port_protocol_rejects_broken_modes` (`double_pull`) | Replay rejects a broken transition that sets `Pulling` without clearing `InReady` |
| `bugPushWithoutPullTest` | Negative control | `port_protocol_rejects_broken_modes` (`push_without_pull`) | Replay rejects a broken transition that skips the `OutReady` check |
| `bugDeliverPushAfterCancelTest` | Negative control | `port_protocol_rejects_broken_modes` (`push_after_cancel`) | Replay rejects a broken delivery that skips the `InClosed` check |
| `bugDeliverCloseBeforePendingPushTest` | Negative control | `port_protocol_rejects_broken_modes` (`close_before_push`) | Replay rejects a broken event decode that drops `Pushing` priority |
| `bugDoubleCompleteTest` | Negative control | `port_protocol_rejects_broken_modes` (`double_complete`) | Replay rejects a broken delivery that allows re-notification after terminal close |
| `bugFailWithoutOutClosedTest` | Negative control | `port_protocol_rejects_broken_modes` (`fail_without_out_closed`) | Replay rejects a broken transition that sets `InFailed` without setting `OutClosed` |
| `bugIgnoredPushKeepsDemandTest` | Negative control | `port_protocol_rejects_broken_modes` | Replay rejects a broken transition that leaves the outlet available after a `push` to a cancelled inlet |
| `bugCancelDropsElementOfEndedUpstreamTest` | Negative control | `port_protocol_rejects_broken_modes` | Replay rejects a broken `cancel` that drops the element after the upstream ended |
| `bugCancelKeepsElementOfOpenUpstreamTest` | Negative control | `port_protocol_rejects_broken_modes` | Replay rejects a broken `cancel` that keeps the element while the upstream is open |

### 2.2 `stage_lifecycle.qnt` -> `crates/stream/kernel/tests/stage_lifecycle_mbt_test.rs`

- Planned replay registration: `mbt-replays/stream-stage-lifecycle.json`
- Target Rust implementation: `fraktor-stream-kernel-domain::stage_shutdown` + `fraktor-stream-kernel::kernel::interpreter::GraphInterpreter`

| Quint `run` | Kind | Stage 1B Rust replay test function | Verification scope / broken mode (negative control) |
|---|---|---|---|
| `normalPortCloseFinalizesStageTest` | Positive witness | `stage_lifecycle_runs_replay_on_interpreter` | `preStart` -> all ports closed -> `postStop` called exactly once |
| `keepGoingDelaysFinalizationUntilClearedTest` | Positive witness | `stage_lifecycle_runs_replay_on_interpreter` | Finalization deferred while `setKeepGoing(true)` is active, then runs when cleared to `false` |
| `completeStageClosesBothPortsAndFinalizesTest` | Positive witness | `stage_lifecycle_runs_replay_on_interpreter` | `completeStage` closes all ports, clears `keepGoing`, and completes normally |
| `failStageClosesBothPortsAndMarksFailedTest` | Positive witness | `stage_lifecycle_runs_replay_on_interpreter` | `failStage` closes all ports, marks output failed, and finalizes |
| `bugDoublePreStartTest` | Negative control | `stage_lifecycle_rejects_broken_modes` (`double_pre_start`) | Replay rejects a duplicate `preStart` |
| `bugDoublePostStopTest` | Negative control | `stage_lifecycle_rejects_broken_modes` (`double_post_stop`) | Replay rejects a duplicate `postStop` |
| `bugFinalizeBeforePreStartTest` | Negative control | `stage_lifecycle_rejects_broken_modes` (`finalize_before_start`) | Replay rejects finalizing a stage that has not started |
| `bugFinalizeWhileKeepGoingTest` | Negative control | `stage_lifecycle_rejects_broken_modes` (`finalize_while_keep_going`) | Replay rejects finalizing while `keepGoing` is still set |
| `bugHandlerAfterStopTest` | Negative control | `stage_lifecycle_rejects_broken_modes` (`handler_after_stop`) | Replay rejects invoking a handler after stop |
| `bugFailWithoutClosingOutTest` | Negative control | `stage_lifecycle_rejects_broken_modes` (`fail_without_close_out`) | Replay rejects a broken transition that fails without closing the output port |

### 2.3 `virtual_publisher.qnt` -> `crates/stream/kernel/tests/virtual_publisher_mbt_test.rs`

- Planned replay registration: `mbt-replays/stream-virtual-publisher.json`
- Target Rust implementation: `fraktor-stream-kernel::kernel::boundary::VirtualPublisher`

| Quint `run` | Kind | Stage 1B Rust replay test function | Verification scope / broken mode (negative control) |
|---|---|---|---|
| `subscribeBeforeRegisterAttachesOnceTest` | Positive witness | `virtual_publisher_runs_replay` | `subscribe` first -> `register_publisher` -> second subscriber rejected |
| `registerBeforeSubscribeAttachesOnceTest` | Positive witness | `virtual_publisher_runs_replay` | `register_publisher` first -> `subscribe` -> second subscriber rejected |
| `cancelTimeoutBeforeRegisterRejectsLaterUserTest` | Positive witness | `virtual_publisher_runs_replay` | `CancelTermination` before registration -> later subscriber rejected |
| `cancelTimeoutAfterRegisterRejectsLaterUserTest` | Positive witness | `virtual_publisher_runs_replay` | `CancelTermination` after registration -> later subscriber rejected |
| `warnTimeoutAllowsSubsequentSubscriptionTest` | Positive witness | `virtual_publisher_runs_replay` | Normal subscription succeeds after `WarnTermination` |
| `bugAcceptSecondSubscriberTest` | Negative control | `virtual_publisher_rejects_broken_modes` (`accept_second`) | Replay rejects a broken variant that accepts a second subscriber |
| `bugSubscribeAfterCancelTimeoutTest` | Negative control | `virtual_publisher_rejects_broken_modes` (`accept_after_timeout`) | Replay rejects a broken variant that accepts a subscription after `CancelTermination` |
| `bugDeliverOnSubscribeWithoutPublisherTest` | Negative control | `virtual_publisher_rejects_broken_modes` (`subscribe_without_pub`) | Replay rejects a broken variant that attaches without a real publisher registered |
| `bugKeepPublisherStateAfterSubscribeTest` | Negative control | `virtual_publisher_rejects_broken_modes` (`keep_publisher_ref`) | Replay rejects a broken variant that fails to transition to `Inert` after attachment |

### 2.4 `boundary_demand.qnt` -> `crates/stream/kernel/tests/boundary_demand_mbt_test.rs`

- Planned replay registration: `mbt-replays/stream-boundary-demand.json`
- Target Rust implementation: `fraktor-stream-kernel-domain::boundary_demand` + `fraktor-stream-kernel::kernel::boundary::{BatchingActorInputBoundary, ActorOutputBoundary}`

| Quint `run` | Kind | Stage 1B Rust replay test function | Verification scope / broken mode (negative control) |
|---|---|---|---|
| `singleSourceRequestOneDeliverAndCompleteTest` | Positive witness | `boundary_demand_runs_replay` | `request(1)` -> 1 element delivered -> complete (including no delivery before demand) |
| `inputBoundaryPrefetchAndBatchReplenishTest` | Positive witness | `boundary_demand_runs_replay` | Initial `size` prefetch request and `max(1, size/2)` batch replenishment |
| `outputDemandSaturatesAndDecrementsOnDeliveryTest` | Positive witness | `boundary_demand_runs_replay` | `i64::MAX` saturation (finite abstraction `MAX_DEMAND = 10` in Quint), decrement by 1 per delivery, and stop after cancel |
| `nonPositiveRequestCancelsAndFailsTest` | Positive witness | `boundary_demand_runs_replay` | Cancel and fail termination when `elements < 1` |
| `bugInputBufferOverrunTest` | Negative control | `boundary_demand_rejects_broken_modes` (`buffer_overrun`) | Rejects a broken variant that allows buffer capacity overrun |
| `bugOverRequestBeyondBufferTest` | Negative control | `boundary_demand_rejects_broken_modes` (`over_request`) | Rejects replenishment exceeding the buffer capacity budget |
| `bugDeliverWithoutDemandTest` | Negative control | `boundary_demand_rejects_broken_modes` (`deliver_without_demand`) | Rejects emitting `on_next` when demand is 0 |
| `bugDemandOverflowWrapsNegativeTest` | Negative control | `boundary_demand_rejects_broken_modes` (`demand_overflow_wraps`) | Rejects a broken variant that wraps demand addition overflow to negative instead of saturating |
| `bugDeliverAfterCancelTest` | Negative control | `boundary_demand_rejects_broken_modes` (`deliver_after_cancel`) | Rejects emitting `on_next` after cancel |
| `bugNonPositiveRequestLeavesOpenTest` | Negative control | `boundary_demand_rejects_broken_modes` (`non_positive_stays_open`) | Rejects a broken variant that stays open on a request smaller than 1 |

---

## 3. Lean 4 theorem targets for `fraktor-stream-kernel-domain`

The table below defines the pure decision functions and theorem statements placed in `fraktor-stream-kernel-domain` (`no_std`, zero external dependencies, `publish = false`), extracted into `tools/lean/` via Charon and Aeneas in stage 1B, and proved with zero `sorry`.

### 3.1 Proof targets and theorem statements

| Module (`crates/stream/kernel-domain/src/`) | Pure functions and value types | Upstream `file:line` | Lean 4 theorem statements (summary) |
|---|---|---|---|
| `port_state.rs` | `PortState`, `pull_in`, `deliver_pull`, `push_out`, `deliver_push`, `complete_out`, `fail_out`, `cancel_in`, `decode_event` | `GraphInterpreter.scala:46-58,646-700,884-935`, `GraphStage.scala:735-752,872-893` | 1. `theorem pull_preserves_phase_exclusivity`: From any state with at most one active phase, a successful `pull_in` yields a state with at most one active phase.<br>2. `theorem push_requires_out_ready`: If `push_out` returns `Ok`, the input state is `OutReady` and not closed.<br>3. `theorem decode_never_push_after_cancel`: When `InClosed` is set, `decode_event` never returns `PortEvent.Push`.<br>4. `theorem decode_push_before_close`: When `OutClosed ∧ Pushing ∧ ¬InClosed` all hold, `decode_event` returns `PortEvent.PushAndReenqueueClose`.<br>5. `theorem fail_sets_out_closed`: After `fail_out`, if `InFailed` is set then `OutClosed` is always set. |
| `boundary_demand.rs` | `request_batch_size(buf_size)`, `dequeue_replenish(batch_rem, batch_size, upstream_completed)`, `add_demand_saturating(current, n)`, `consume_demand(current)` | `ActorGraphInterpreter.scala:174,209-223,295-299,457-461,584-594` | 1. `theorem batch_size_bounds`: For `size > 0`, `1 ≤ request_batch_size size ∧ request_batch_size size ≤ size`.<br>2. `theorem replenish_preserves_budget`: When `batch_rem ≤ batch_size` and the budget invariant holds, `in_flight + buf_count ≤ buf_size` still holds after `dequeue_replenish`.<br>3. `theorem saturating_demand_never_negative`: When `n ≥ 1` and `d ≥ 0`, `d ≤ add_demand_saturating d n ≤ i64::MAX`.<br>4. `theorem consume_demand_decrements_positive`: For `d > 0`, `consume_demand d = d - 1` (upstream decrement contract at `ActorGraphInterpreter.scala:458`).<br>5. `theorem non_positive_request_rejected`: For `n < 1`, `validate_request n = Err(NonPositiveRequest)`. |
| `input_buffer_config.rs` | `validate_input_buffer_sizes(initial, max)` | `ActorMaterializer.scala:259-265`, `ActorGraphInterpreter.scala:162-163` | 1. `theorem valid_buffer_is_power_of_two`: If `validate_input_buffer_sizes initial max = Ok cfg`, then `initial > 0 ∧ initial ≤ max ∧ isPowerOfTwo max`.<br>2. `theorem zero_or_exceeding_rejected`: If `initial = 0 ∨ initial > max ∨ ¬isPowerOfTwo max`, returns `Err`. |
| `cancellation_strategy.rs` | `resolve_cancellation_outcome(strategy, cause)` | `GraphStage.scala:932-955` | 1. `theorem complete_strategy_never_fails`: `CompleteStage` returns `StageOutcome.Complete` for every `cause`.<br>2. `theorem fail_strategy_always_fails`: `FailStage` returns `StageOutcome.Fail(cause)` for every `cause`.<br>3. `theorem propagate_failure_distinguishes_normal_cancel`: `PropagateFailure` returns `Complete` for `NoMoreElementsNeeded` and `StageWasCompleted`, and `Fail(cause)` for all other causes. |
| `stage_shutdown.rs` | `ShutdownCounter` (`complete_connection`, `set_keep_going`, `is_completed`) | `GraphInterpreter.scala:60-61,253,825-858` | 1. `theorem not_completed_while_keep_going`: While `keep_going = true`, `is_completed = false`.<br>2. `theorem completed_iff_zero_and_not_keep_going`: `is_completed = true ↔ active_ports = 0 ∧ keep_going = false`.<br>3. `theorem disable_keep_going_triggers_only_when_was_set`: Clearing `keep_going = false` again does not schedule finalization twice (`GraphInterpreter.scala:849-856`). |

### 3.2 Out-of-scope classification for Lean under the strict 4-category policy

Under the owner's strict 4-category policy (1: interior mutability, locks, threads, concurrency, scheduler-driven logic; 2: I/O, FFI, external environment adaptors; 3: CI, scripts, documentation, test harnesses only; 4: thin delegation and type wiring), only items from the 4 `.qnt` specs that cannot be extracted into pure decisions are marked out of Lean scope.

| `.qnt` | `Lean` legacy-1884 (extracted to `fraktor-stream-kernel-domain` and proved in Lean 4 in stage 1B) | Out of Lean scope (strict 4-category rationale + alternative verification) |
|---|---|---|
| `port_protocol.qnt` | `atMostOneActivePhase`, `noPushWithoutPull`, `noPushDeliveredAfterCancel`, `pendingPushDeliveredBeforeClose`, `terminalSignalAtMostOnce`, `failedFlagRequiresOutClosed`, `pullIn`, `deliverPull`, `pushOut`, `deliverPush`, `completeOut`, `failOut`, `cancelIn`, `deliverCancel`, `deliverCompleteOrFail`, `dropStaleClosedEvent` | `idle` (Category 4: terminal model stutter helper; verified by Quint/Apalache) |
| `stage_lifecycle.qnt` | `noFinalizationWhilePortsOpenOrKeepGoing`, `failStageMarksOutClosed`, `closeInPort`, `closeOutPort`, `enableKeepGoing`, `disableKeepGoing`, `completeStageAction`, `failStageAction` | `preStartAtMostOnce`, `postStopAtMostOnce`, `postStopRequiresPreStart`, `noHandlerBeforeStartOrAfterStop`, `preStartStage`, `finalizeStageAction`, `idle` (Category 1: stage lifetime and mutable handler-table ordering inside `GraphInterpreter`; verified by Quint/Apalache + stage 1B MBT) |
| `virtual_publisher.qnt` | None (all state transitions involve cross-thread lock or atomic CAS and timer-driven race resolution) | `atMostOneRealSubscriber`, `noRealSubscriberAfterCancelTimeout`, `realSubscriberRequiresPublisher`, `inertAfterRealSubscription`, `userSubscribeFirst`, `userSubscribeAfterRegister`, `userSubscribeRejected`, `registerPublisherFirst`, `registerPublisherAfterSubscribe`, `timeoutCancelEmpty`, `timeoutCancelWithPublisher`, `timeoutWarn`, `idle` (Category 1: concurrent races across island thread, user thread, and scheduler timer with closed-interval lock / CAS ordering; verified by Quint/Apalache + stage 1B MBT) |
| `boundary_demand.qnt` | `inputBufferNeverOverruns`, `inputRequestedMatchesBufferBudget`, `outputNoDeliveryWithoutDemand`, `outputDemandWithinBounds`, `outputNoDeliveryAfterCancel`, `outputNonPositiveRequestFailsAndCancels`, `inReceiveSubscribe`, `inReceiveNext`, `inDequeueToStage`, `inCompleteUpstream`, `inCancelDownstream`, `outRequestAny`, `outRequestNonPositive`, `outDeliverNext`, `outCompleteUpstream`, `outCancelDownstream` | `idle` (Category 4: terminal model stutter helper; verified by Quint/Apalache) |
