# Stream stage 2 formal verification, MBT, Lean 4, and SpecKit design (#1886)

English | [日本語](stream-stage2-verification-design.ja.md)

- Target issue: `#1886` (parent `#1842`, stream stage 2A forward spec chain first -> stage 2B implementation)
- Pinned upstream baseline: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Reference plans: `docs/design/stream-port-plan.md`, `docs/design/stream-stage1-verification-design.md`, `docs/design/stream-exclusion-inquiry/bundle2-tck-rules.md`
- Scope constraint: Stage 2A stays strictly within `specs/requirements/`, `crates/fraktor-stream-kernel/specs/`, `quint-verify/`, and `docs/design/`, and does not touch Classic `impl Actor`.

---

## 1. Forward specification chain and clean-room Quint specifications

Following the one-domain-per-`.qnt` rule in `tools/requirements-trace/requirements_trace.py`, stage 2A adds the `graph_interpreter` domain (code `SGI`) and expands the existing `port_protocol` (`SPP`) and `stage_lifecycle` (`SSL`) domains to full stage 2 scope.

### 1.1 Domains and clean-room Quint specifications

| Domain (`specs/requirements/<domain>/`) | Code | Clean-room `.qnt` | `quint-verify/*.json` | Role in stage 2A | Primary upstream `file:line` |
|---|---|---|---|---|---|
| `graph_interpreter` | `SGI` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `quint-verify/graph_interpreter.json` | New: `eventLimit`, `chasing`, failure propagation, supervision, multi-stage lifecycle, and TCK bundle 2 linked invariants | `GraphInterpreter.scala:241-263,341-410,454-580,646-728,752-935`, `Supervision.scala:20-99` |
| `port_protocol` | `SPP` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `quint-verify/port_protocol.json` | Supplement: `chasedPush` / `chasedPull` slots and chasing abort plus queue re-enqueue on terminal signals (`SRS-SPP-003`, `EARS-SPP-007..008`) | `GraphInterpreter.scala:870-935`, `ChasingEventsSpec.scala:101-129`, `GraphInterpreterPortsSpec.scala:27-96` |
| `stage_lifecycle` | `SSL` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `quint-verify/stage_lifecycle.json` | Completion: deferring `EmittingCompletion` while `Emitting` is pending and immediate abort on `failStage` (`SRS-SSL-003`, `EARS-SSL-007..008`), plus wiring all 4 `KeepGoingStageSpec` cases | `GraphStage.scala:910-979,1241-1270`, `GraphStageLogicSpec.scala:193-241`, `KeepGoingStageSpec.scala:106-216` |

### 1.2 Mapping of all 11 upstream specs in stage 2

| # | Upstream spec (Pekko v2.0.0) | Static cases | Owning domain (`links.yaml`) | Stage 2B port destination and policy |
|---:|---|---:|---|---|
| 1 | `ChasingEventsSpec` | 3 | `graph_interpreter` (`SCN-SGI-002`) + `port_protocol` (`SCN-SPP-004..005`) | `crates/fraktor-stream-kernel/tests/chasing_events_spec.rs` |
| 2 | `GraphInterpreterFailureModesSpec` | 9 | `graph_interpreter` (`SCN-SGI-003`, `SCN-SGI-006`) | `crates/fraktor-stream-kernel/tests/graph_interpreter_failure_modes_spec.rs` |
| 3 | `GraphInterpreterPortsSpec` | 31 | `graph_interpreter` + `port_protocol` (both `chasing = false` and `chasing = true` paths) | `crates/fraktor-stream-kernel/tests/graph_interpreter_ports_spec.rs` |
| 4 | `GraphInterpreterSpec` | 14 | `graph_interpreter` (`SCN-SGI-001`, `SCN-SGI-005`, `SCN-SGI-006`) | `crates/fraktor-stream-kernel/tests/graph_interpreter_spec.rs` |
| 5 | `GraphStageLogicSpec` | 17 | `graph_interpreter` (`SCN-SGI-005`, `GAP-SGI-002..003`) + `stage_lifecycle` (`SCN-SSL-005`) | `crates/fraktor-stream-kernel/tests/graph_stage_logic_spec.rs` |
| 6 | `InstrumentationPointsSpec` | 1 | `graph_interpreter` (`GAP-SGI-001`) | **Stage 2 substitute test target**: instead of JVM OpenTelemetry Java Agent reflection checks, verify instrumentation boundary hook invocations corresponding to `GraphInterpreter::process_push` (once per push, invariant as context propagation point) in Rust test `instrumentation_points_spec.rs` |
| 7 | `InterpreterSpec` | 24 | `graph_interpreter` | `crates/fraktor-stream-kernel/tests/interpreter_spec.rs` |
| 8 | `InterpreterStressSpec` | 5 | `graph_interpreter` (`SCN-SGI-001`) | `crates/fraktor-stream-kernel/tests/interpreter_stress_spec.rs` (no `#[ignore = "..."]`; sized to finish within normal CI time while still verifying long chains) |
| 9 | `InterpreterSupervisionSpec` | 9 | `graph_interpreter` (`SCN-SGI-004`) | `crates/fraktor-stream-kernel/tests/interpreter_supervision_spec.rs` |
| 10 | `KeepGoingStageSpec` | 4 | `stage_lifecycle` (`SCN-SSL-001..004, 006`) | `crates/fraktor-stream-kernel/tests/keep_going_stage_spec.rs` |
| 11 | `LifecycleInterpreterSpec` | 13 | `graph_interpreter` (`SCN-SGI-005`, `SCN-SGI-006`) | `crates/fraktor-stream-kernel/tests/lifecycle_interpreter_spec.rs` |

### 1.3 TCK bundle 2 (`bundle2-tck-rules.md`) linked invariants

All 6 invariants assigned to `graph_interpreter.qnt` by `docs/design/stream-exclusion-inquiry/bundle2-tck-rules.md` are defined under the same names in `graph_interpreter.qnt` and conjoined into `invariant`.

| TCK bundle 2 rule | `graph_interpreter.qnt` invariant name | Scope checked in model vs. complementary verification | Scenario / EARS |
|---|---|---|---|
| `other_harness_and_processor` (immediate upstream `onError` propagation) | `upstreamErrorPropagatesDownstream` | Upstream failure propagates to downstream failure (actual delivery order verified by stage 2B MBT and `GraphInterpreterFailureModesSpec`) | `SCN-SGI-003` / `EARS-SGI-006` |
| `spec202` (async boundary dispatch) | `asyncBoundaryDispatch` | In-island chasing budget stays bounded (`0 <= chaseCounter <= CHASE_LIMIT`) and push/pull slots are tracked independently (cross-island async dispatch verified in stage 3 `ActorGraphInterpreterSpec` and `boundary_demand.qnt`) | `SCN-SGI-002` / `EARS-SGI-003` |
| `spec207` (single-island serialization) | `singleIslandSerialized` | At most one handler runs concurrently inside an island (`concurrentHandlers <= 1`) | `SCN-SGI-003` / `EARS-SGI-006` |
| `spec211` (happens-before preservation) | `happensBeforePreserved` | Checks stage lifecycle ordering (`preStart` precedes other callbacks) and at-most-once delivery of re-enqueued terminals (`terminalDeliveredCount <= 1`). Cross-thread memory happens-before is guaranteed by Rust channel/`Mutex` synchronization and stage 3 boundary tests | `SCN-SGI-003` / `EARS-SGI-006..007` |
| `spec304` (non-blocking, bounded `request`) | `nonBlockingRequest` | Checks bounded execution where dequeued events stay within `eventLimit`. Absence of I/O waits or blocking is verified by `no_std` island design, stage 2B synchronous call tests, and TCK substitute Rust tests | `SCN-SGI-001` / `EARS-SGI-001` |
| `spec305` (non-blocking `cancel` and signal preservation) | `nonBlockingCancel` | Checks that cancel during chasing re-enqueues the terminal signal without losing it. Non-blocking call behavior is verified by `no_std` island design and stage 2B synchronous call tests | `SCN-SGI-002` / `EARS-SGI-003` |

---

## 2. 1:1 Rust MBT replay design for stage 2B

Stage 2B adds `mbt-replays/stream-graph-interpreter.json` and extends the existing `mbt-replays/stream-port-protocol.json` and `mbt-replays/stream-stage-lifecycle.json` with stage 2 replay tests.

### 2.1 `graph_interpreter.qnt` -> `crates/fraktor-stream-kernel/tests/graph_interpreter_mbt_test.rs`

- Planned replay registration: `mbt-replays/stream-graph-interpreter.json`
- Target Rust implementation: `fraktor-stream-kernel-domain::{port, lifecycle, supervision}` + `fraktor-stream-kernel::kernel::interpreter::GraphInterpreter`

| Quint `run` | Kind | Stage 2B Rust replay test function | Verification scope / negative control |
|---|---|---|---|
| `eventLimitSuspendsAndResumesFairlyTest` | Positive witness | `graph_interpreter_runs_replay` | Bounded stop at `execute(event_limit)`, `is_suspended()`, and fair resumption on subsequent execution |
| `chasedTerminalReenqueuesSafelyTest` | Positive witness | `graph_interpreter_runs_replay` | Terminal signal during chasing clears slot, re-enqueues, and delivers |
| `handlerFailureAbortsChaseAndPropagatesTest` | Positive witness | `graph_interpreter_runs_replay` | `report_stage_error` triggers `fail_stage`, aborts chasing, cancels upstream, and propagates failure downstream |
| `supervisionResumeRestartStopTest` | Positive witness | `graph_interpreter_runs_replay` | State transition match for `Resume`, `Restart`, and `Stop` directives |
| `orderedInitAndCascadingFinalizationTest` | Positive witness | `graph_interpreter_runs_replay` | Ordered `init`, cascading finalization, and `is_completed()` |
| `postStopFailureIsolatedAndFinishReleasesAllTest` | Positive witness | `graph_interpreter_runs_replay` | `post_stop` failure isolation and full stage/connection reference release in `finish()` |
| `bugExceedEventLimitTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`exceed_event_limit`) | Rejects a broken loop that exceeds `event_limit` (Apalache `mutantStep` target) |
| `bugExceedChaseLimitTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`exceed_chase_limit`) | Rejects broken chasing that exceeds `chase_limit` |
| `bugLoseChasedTerminalTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`lose_chased_terminal`) | Rejects a broken transition that fails to re-enqueue a terminal during chasing |
| `bugFailWithoutAbortChaseTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`fail_without_abort_chase`) | Rejects a broken `report_stage_error` that does not abort chasing on failure |
| `bugResumeClosesStageTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`resume_closes_stage`) | Rejects broken supervision that closes ports on `Resume` |
| `bugConcurrentHandlersInIslandTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`concurrent_handlers`) | Rejects a broken state that permits multiple concurrent handlers in one island |
| `bugFinalizeUnstartedStageTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`finalize_unstarted`) | Rejects a broken sweep that invokes `post_stop` on an unstarted stage |
| `bugAbortOnPostStopFailureTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`abort_on_post_stop_failure`) | Rejects a broken `finish` that aborts remaining cleanup after a `post_stop` failure |
| `bugCompletedWhileSuspendedTest` | Negative control | `graph_interpreter_rejects_broken_modes` (`completed_while_suspended`) | Rejects a broken check that reports `is_completed` true while queued events remain |

### 2.2 Stage 2B additions to existing MBT tests

| Existing test | Added Quint `run`s | Verification scope |
|---|---|---|
| `port_protocol_mbt_test.rs` | `chasedPushThenCompleteReenqueuesTest`, `chasedPushThenFailReenqueuesTest`, `chasedPullThenCancelReenqueuesTest`, `bugLoseCloseOnChasedPushTest`, `bugLoseCancelOnChasedPullTest` | Queue re-enqueue on `complete`, `fail`, and `cancel` along chasing paths, plus negative controls |
| `stage_lifecycle_mbt_test.rs` | `deferredEmitCompletesAfterFlushTest`, `failStageAbortsPendingEmitTest`, `bugCloseOutWhilePendingEmitTest`, `bugFailLeavesPendingEmitTest` | Deferring `complete_stage` while `Emitting` is pending (`EmittingCompletion`) and immediate abort on `fail_stage` |

---

## 3. `GraphInterpreterSpecKit` design (stage 2B)

Following upstream `stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala`, build a test kit at `crates/fraktor-stream-kernel/tests/support/graph_interpreter_spec_kit.rs` (plus test-only helper modules as needed) that drives and observes `GraphInterpreter` using only the `no_std` public API of `fraktor-stream-kernel`, without starting an `ActorSystem` or `Materializer`.

### 3.1 Components and responsibilities

| Component | Upstream counterpart | Responsibilities and interface |
|---|---|---|
| `InterpreterTestEvent` | `TestEvent` (`RequestOne`, `OnNext`, `OnComplete`, `OnError`, `Cancel`, `PreStart`, `PostStop`) | Enum of observed events recorded by boundary probes and stages. `last_events()` drains the events recorded since the previous step |
| `UpstreamProbe<T>` | `UpstreamBoundaryStageLogic` / `UpstreamProbe` | 0-in 1-out boundary `StageLogic`. Executes `on_next(elem)`, `on_next_and_complete(elem)`, `on_complete()`, and `on_error(err)` with an explicit `event_limit`, and records received `on_pull` and `on_downstream_finish` as `InterpreterTestEvent` |
| `DownstreamProbe<T>` | `DownstreamBoundaryStageLogic` / `DownstreamProbe` | 1-in 0-out boundary `StageLogic`. Executes `request_one()` and `cancel(cause)` with an explicit `event_limit`, and records received `on_push`, `on_upstream_finish`, and `on_upstream_failure` |
| `InterpreterBuilder` | `TestSetup::builder(...)` | Registers stages and boundary probes, wires `(out_stage, out_port) -> (in_stage, in_port)`, constructs `GraphInterpreter`, and calls `init()` |
| `OneBoundedSetup` / `OneBoundedSetupWithDecider` | `OneBoundedSetup` / `OneBoundedSetupWithDecider` | Shortcut that chains `UpstreamProbe` and `DownstreamProbe` around a sequence of 1-in 1-out stages, distributing `Supervision::Decider` attributes to all stages |
| `PortTestSetup` | `PortTestSetup(chasing: Boolean)` | Issues `push`, `pull`, `grab`, `complete`, `fail`, and `cancel` directly on both ends (`out` / `in`) of one connection, driving all 31 cases under both `chasing = false` (`chase_limit = 0`) and `chasing = true` (`chase_limit = 16`) |
| `FailingStageSetup` | `FailingStageSetup` | Injects deliberate failures (`Err(StreamError)` and std panic) into `on_pull`, `on_push`, `on_upstream_finish`, `on_upstream_failure`, `on_downstream_finish`, `pre_start`, and `post_stop` hooks |
| `FuzzingSeed` | `fuzzingMode: Boolean` | Uses `GraphInterpreter::with_fuzzing_seed(seed: u64)` so random swaps in `dequeue()` are deterministic and reproducible, preventing CI flakes |

### 3.2 `GraphInterpreter` public API additions (stage 2B)

- `GraphInterpreter::execute(&mut self, event_limit: usize) -> usize` (returns unused `events_remaining`, matching `GraphInterpreter.scala:491,579`)
- `GraphInterpreter::is_suspended(&self) -> bool` (`queue_head != queue_tail`)
- `GraphInterpreter::is_completed(&self) -> bool` (`running_stages == 0 && !self.is_suspended()`)
- `GraphInterpreter::finish(&mut self)` (runs `post_stop` on unfinalized stages, isolates failures, and releases all stage and connection slot references)
- `GraphInterpreter::to_snapshot(&self) -> RunningInterpreterSnapshot` (outputs `<completed>` labels and connection states `ShouldPull`, `ShouldPush`, `Closed`)

---

## 4. Unified failure contract `Result<_, StreamError>` policy

Apply the unified failure contract established in stage 1B (PR `#2220`) for `fraktor-stream-kernel` consistently across all stage 2B interpreter paths. Classic `impl Actor` is not touched.

| Failure site | Contract and capture path | `GraphInterpreter` behavior |
|---|---|---|
| `InHandler` / `OutHandler` (`on_push`, `on_pull`, `on_upstream_finish`, `on_upstream_failure`, `on_downstream_finish`) | Returns `Result<(), StreamError>`. Under `std`, wraps execution with `ExecutionHost::catch` to convert panics into `StreamError` | Passes `Err(err)` to `report_stage_error(err)`, logs per `LogLevels` attributes, calls `active_stage.fail_stage(err)`, resets `chase_counter = 0`, and re-enqueues `chased_push` / `chased_pull` |
| `pre_start` | `Result<(), StreamError>` + `std` panic safety net | On failure, logs, calls `logic.fail_stage(err)`, advances `initialized_stages`, and finalizes in `after_stage_has_run` |
| `post_stop` | `Result<(), StreamError>` + `std` panic safety net | On failure, logs and absorbs the error so remaining stage finalization and `finish()` reference cleanup proceed (`GraphInterpreterFailureModesSpec`, `LifecycleInterpreterSpec`) |
| Supervision-aware operators (`Map`, `Expand`, and similar) | Converts default closure panics (`std`) and `try_*` `Err` values into `StreamError` and passes them to `Supervision::Decider` | `Directive::Resume` drops the element and pulls again with ports open; `Directive::Restart` resets operator state and continues; `Directive::Stop` calls `fail_stage(err)` to cancel upstream and propagate failure downstream |
| Protocol violations (double `pull`, unrequested `push`, unarrived `grab`) | Domain checks returning `PortProtocolError` (`StageContext::pull` / `push` / `grab`) | `GraphInterpreterPortsSpec` observes `Err(PortProtocolError::...)`; when returned via `?` from a handler, flows into `report_stage_error` as `StreamError` |

---

## 5. Pure decision targets for Lean 4 in `fraktor-stream-kernel-domain` (stage 2B)

Extract pure domain decisions added in stage 2 into `crates/fraktor-stream-kernel-domain` (`#![no_std]`, zero external dependencies, `tools/lean/StreamDomain/`), built in stage 1B, and prove them in Lean 4 with zero `sorry` after Charon and Aeneas extraction in stage 2B.

### 5.1 Pure decisions and theorem statements added in stage 2B

| Module (`crates/fraktor-stream-kernel-domain/src/`) | Pure functions and value types | Upstream `file:line` | Lean 4 theorem statements (summary) |
|---|---|---|---|
| `port/port_state.rs` (extended) | `PortChaseState`, `pull_in_chased`, `push_out_chased`, `complete_out_with_chase`, `fail_out_with_chase`, `cancel_in_with_chase` | `GraphInterpreter.scala:870-935` | 1. `theorem complete_aborts_chased_push`: Calling `complete_out_with_chase` with `chased_push = true` yields `chased_push' = false ∧ enqueue = true`.<br>2. `theorem fail_aborts_chased_push`: Calling `fail_out_with_chase` with `chased_push = true ∧ ¬in_closed` yields `chased_push' = false ∧ enqueue = true ∧ out_closed' = true ∧ in_failed' = true`.<br>3. `theorem cancel_aborts_chased_pull`: Calling `cancel_in_with_chase` with `chased_pull = true ∧ ¬out_closed` yields `chased_pull' = false ∧ enqueue = true ∧ in_closed' = true`. |
| `interpreter/event_budget.rs` (new) | `EventBudget` (`consume_one`, `initial_chase_budget(chase_limit, remaining)`), `ChaseBudget` (`try_consume`) | `GraphInterpreter.scala:241,497-503,870-882` | 1. `theorem consume_never_exceeds_limit`: `consume_one` succeeds only when `remaining > 0`, and `processed' ≤ limit`.<br>2. `theorem chase_budget_bounded_by_both`: `initial_chase_budget chase_limit remaining ≤ chase_limit ∧ initial_chase_budget chase_limit remaining ≤ remaining`.<br>3. `theorem fuzzing_zero_chase_never_consumes`: When `chase_limit = 0`, `try_consume` always returns `false`. |
| `lifecycle/emitting_state.rs` (new) | `EmittingLifecycleState` (`on_complete_stage`, `on_flush_emit`, `on_fail_stage`) | `GraphStage.scala:910-914,957-978,1241-1247` | 1. `theorem complete_defers_while_emitting`: When `pending_emit = true`, `on_complete_stage` yields `out_closed' = false ∧ deferred_complete' = true`.<br>2. `theorem flush_closes_when_deferred`: When `pending_emit = true ∧ deferred_complete = true`, `on_flush_emit` yields `pending_emit' = false ∧ out_closed' = true`.<br>3. `theorem fail_aborts_emitting`: From any state, `on_fail_stage` yields `pending_emit' = false ∧ out_closed' = true ∧ out_failed' = true`. |
| `supervision/supervision_outcome.rs` (new) | `resolve_supervision_outcome(directive)` -> `SupervisionOutcome::{DropAndPull, ResetAndPull, FailStage}` | `Supervision.scala:20-99` | 1. `theorem resume_keeps_stage_open`: `resolve_supervision_outcome Resume = DropAndPull` (does not close).<br>2. `theorem restart_resets_and_keeps_open`: `resolve_supervision_outcome Restart = ResetAndPull`.<br>3. `theorem stop_fails_stage`: `resolve_supervision_outcome Stop = FailStage`. |

### 5.2 Out-of-scope classification for Lean (strict 4-category rationale)

| Target | Strict 4-category rationale | Alternative verification |
|---|---|---|
| `GraphInterpreter` event loop, mutable handler-table dispatch, `after_stage_has_run` cascade sweep, and `finish()` reference release | Category 1: interior mutable state, dynamic dispatch (`Box<dyn InHandler>` / `Box<dyn OutHandler>`), and callback reentrancy ordering | `graph_interpreter.qnt` (Apalache verification + `mutantStep`) + stage 2B 1:1 Rust MBT + 11 ported Pekko specs |
| `std` panic capture via `ExecutionHost::catch`, `LogLevels` logging, and `FuzzingSeed` random swap | Category 2: external execution environment and I/O boundary | Stage 2B `GraphInterpreterFailureModesSpec`, `InterpreterSupervisionSpec`, `GraphInterpreterPortsSpec` |
| Stage 2A itself (SRS, EARS, Gherkin, Quint specs, and design docs only) | Category 3: CI, scripts, documentation, and spec models only (no production Rust code modified) | `requirements_trace.py check --all`, `verify-snapshot`, `quint test`, Spark Apalache, `heavy-queue-remote-check --core-only` |
