# Stream stage 8 verification design: flow control forward spec chain, clean-room Quint, MBT, and Lean 4 handoff contract (#1896)

English | [日本語](./stream-stage8-verification-design.ja.md)

- **Target issue**: `#1896` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 8)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 8A (6-domain forward spec chain, 6 clean-room Quint specs, `quint-verify/*.json`, `mbt-replays/stream-*.json`) to stage 8B and later stages (implementation, Lean 4 proofs, MBT replay, and Pekko spec ports).
- **Out-of-Lean scope (stage 8A)**: Strict Category 3. Stage 8A contains only specs, design documents, Quint definitions, and registration JSON files, with no pure Rust decision code. Lean 4 proofs are added in stage 8B and later implementation PRs in the same PR that extracts pure decision logic into `fraktor-stream-kernel-domain` (§4).

---

## 1. 6-domain split and 8 specs, 160 cases (zero gaps)

Following the `requirements_trace.py` rule of one domain per `.qnt` file, the 8 specs of stage 8 are assigned to 6 domains by state machine. Because `HubSpec` has cases with identical names across the three hub types (such as `work in the happy case`) and cases are matched by `(node, name)`, all three hub types are grouped into one domain.

| # | Domain (`specs/requirements/<domain>/`) | `domain_code` | `.qnt` (`crates/fraktor-stream-kernel/specs/`) | Assigned specs | Static cases | Primary upstream `file:line` |
|---:|---|---|---|---|---:|---|
| 1 | `kill_switch` | `SKS` | `kill_switch.qnt` | `FlowKillSwitchSpec` | 18 | `KillSwitch.scala:65-81,167-198,216-233,257-321` |
| 2 | `hub` | `SHB` | `hub.qnt` | `HubSpec` | 55 | `scaladsl/Hub.scala:227-430,576-992,1296-1480` |
| 3 | `bounded_queue` | `SBQ` | `bounded_queue.qnt` | `BoundedSourceQueueSpec`, `QueueSourceSpec` | 12 + 30 | `impl/BoundedSourceQueue.scala:29-183`, `impl/QueueSource.scala:42-237` |
| 4 | `sink_queue` | `SSQ` | `sink_queue.qnt` | `QueueSinkSpec` | 16 | `impl/Sinks.scala:288-383` |
| 5 | `monitor_watch_termination` | `SMW` | `monitor_watch_termination.qnt` | `FlowMonitorSpec`, `FlowWatchTerminationSpec` | 7 + 6 | `impl/fusing/GraphStages.scala:134-242`, `FlowMonitor.scala:25-77` |
| 6 | `switch_map` | `SSM` | `switch_map.qnt` | `FlowSwitchSpec` | 16 | `impl/fusing/Switch.scala:40-135` |
| - | **Total** | - | **6 `.qnt` files** | **8 specs** | **160** | - |

- `requirements_trace.py check --all` reports 0 findings. Across the 6 domains, there are 160 upstream cases, 160 linked, 0 excluded, 0 in other domains, and 0 gaps.
- Every case carries `GAP-<CODE>-001` (`unported-stage8`, `#1896`). Rust implementation and spec porting take place in stage 8B and later.
- Cross-stage dependencies and deferred items:
  - `GAP-SSM-002` (`#1895`): `bubble up substream materialization exception` and `propagate attributes to inner streams` depend on the stage 7 SubFlow foundation (`SubSinkInlet`, `subFusingMaterializer`).
  - `GAP-SBQ-003` (`#1896`): `QueueSource` in `bounded_queue.qnt` models only `maxBuffer = 1` with `Backpressure` and `Fail`. The 11 cases that use the `maxBuffer = 0` branch (`QueueSource.scala:135-175`) or `DropHead`, `DropTail`, and `DropBuffer` (`:85-106`) are linked to the closest scenarios and tagged with this GAP. Stage 8C extends the `.qnt` spec before removing this GAP.
  - `GAP-SBQ-002` and `GAP-SSQ-002` (`#1896`): `materialize to a queue which is seamlessly translatable between scala and java DSL` is deferred pending an owner decision on Java DSL handling (`stream-port-plan.md` §3.2). No exclusion decision has been made.
- In `ledger/nodes.yaml`, `QueueSourceSpec` lists `test_cases_approx: 31`, whereas the static count is 30. The ledger is out of scope for stage 8A, so recounting is left to `#1846`.

### 1.1 Difference between task prompt and repository layout

The initial task prompt referenced `specs/requirements/stream_stage8*/` and `ledger/quint-verify/`. The actual repository layout (used in stages 4A through 6A and enforced by the verifier) places specs under `specs/requirements/<domain>/` matching the `.qnt` stem, and places `quint-verify/` and `mbt-replays/` at the repository root. This design follows the actual repository layout and keeps the `.qnt` names listed in issue `#1896` (`kill_switch.qnt`, `hub.qnt`, `bounded_queue.qnt`).

---

## 2. Clean-room Quint structure and the 3 Rust-specific abnormal transition aspects

All 6 specs were written solely from upstream source code and tests. Each spec stores state in a single record `st` and provides `init`, `step`, `invariant`, positive witness runs, negative control runs, and `mutantStep`.

The 3 aspects approved by the owner on 2026-12-10 ((1) in-flight and deferred work between `pop` and completion, (2) unexecuted `Drop` after enqueue, and (3) callback reentrancy) are encoded in the state transitions, invariants, and negative controls of each spec as follows.

| Spec | (1) in-flight / deferred | (2) Unexecuted `Drop` | (3) Callback reentrancy |
|---|---|---|---|
| `kill_switch` | `pend0` and `pend1` (notifications extracted under lock and not yet delivered outside the lock). Invariant `signaledRunningFlowIsNotified`; negative controls `bugSnapshotMissesListener`, `bugLateMaterializeRuns` | `finishNormally*` discards remaining notifications. Invariant `terminalTransitionAtMostOnce`; negative control `bugDeliverToStoppedFlow` | `ignoredSignal` inside `inCallback`. Invariants `noCallbackUnderLock`, `signalFirstWins`; negative control `bugDeliverUnderLock` |
| `hub` | Queued `Register` in MergeHub (`mp*==1`) and pending registrations in BroadcastHub (`bc*==1`) | `mergeConsumerCancel` cancels queued registrations (`mergeStopCancelsProducers`). Closing BroadcastHub notifies pending registrations (`broadcastClosedNotifiesConsumers`). PartitionHub failure reaches registered consumers; for unread elements that upstream may drop on failure, the model takes the dropping branch and clears the queue (`partitionClosedNotifiesConsumers`), whereas normal completion keeps the queue until consumers drain it (`partitionElementsAccounted`). Negative controls `bugStopLeavesQueuedRegister`, `bugCloseSkipsPendingRegistration`, `bugPartitionCloseSkipsConsumer`, `bugPartitionFinishDropsBuffered` | Calls `Initialize` outside the lock (`broadcastNoCallbackUnderLock`). Negative control `bugInitializeUnderLock` |
| `bounded_queue` | Callback scheduled after clearing `NeedsActivation` (`bActivation`), and unprocessed QueueSource offers (`qInbox`). Invariant `boundedNoLostWakeup`; negative control `bugOfferKeepsNeedsActivation` | Elements dropped on failure or cancellation (`boundedStopClearsQueue`, `boundedDiscardOnlyOnFailure`), and resolving unprocessed offers on stop (`queueStopResolvesInbox`). Negative controls `bugStopKeepsQueue`, `bugStopLeavesInbox` | Offer invoked inside a result callback (`queueReentrantOffer`). Invariant `queueNoNestedProcessing`; negative control `bugReentrantOfferProcessedInline` |
| `sink_queue` | Unprocessed pulls (`inbox`) and waiting pulls (`reqs`). Invariant `waitingPullOnlyWhenEmpty`; negative controls `bugPushIgnoresWaitingPull`, `bugFinishLeavesWaitingPull` | Cancellation and abnormal termination fail all pulls (`stopResolvesPulls`). Negative control `bugStopLeavesPulls` | Pull invoked inside a result callback (`reentrantPull`). Invariant `noNestedProcessing`; negative control `bugReentrantPullInline` |
| `monitor_watch_termination` | Terminal signal determines the result before `postStop` runs. Invariant `watchCompletedOnce`; negative controls `bugPostStopRecompletesWatch`, `bugPostStopOverwritesMonitor` | `abruptTermination` stops without a prior signal. Invariant `watchMatchesPhase`; negative control `bugAbruptLeavesWatchPending` | Future callback (`invokeWatchCallback`) runs after completion. Invariant `callbackSeesCompletedFuture`; negative control `bugNotifyBeforeComplete` |
| `switch_map` | Element waiting at sub-inlet (`subAvail`) and late events from a cancelled substream (`staleEvents`) | `staleEventDropped` discards late events. Invariant `noStaleEmission`; negative control `bugEmitStaleElement` | Completion of a previous substream arriving during a switch. Invariant `singleLiveSubstream`; negative control `bugStaleFinishRemovesCurrent` |

- No behavior absent from upstream is required. Invoking callbacks outside the lock is specified as the lock-based equivalence condition (`stream-port-plan.md` §2.12 and §2.13) when porting upstream `AtomicReference` CAS and asynchronous callbacks (`KillSwitch.scala:71-73,177-181`, `Hub.scala:655-670,905-927`) to Rust locks.
- Two properties cannot be violated by state inspection alone. In `switch_map.qnt`, `noStaleEmission` is a provenance property tracking which substream generation produced each emitted element; it always holds under `step` and is violated only by the negative control `bugEmitStaleElement`. Stage 8F MBT observes this by tagging emitted elements with their generation. In MergeHub, rejecting admission when the aggregate buffer is full (`Hub.scala:303,384-398`) is checked through the expected state (`mp1 == 3`) of `mergeAdmissionAndDrainingTest` and `pure def mergeBufferFull` rather than a state invariant. Rejection during draining is expressed as the concrete-state invariant `mergeNoAdmissionWhileDraining` (using per-producer `mAtDrain0` and `mAtDrain1`), requiring every live producer to have been live when draining began. Because it compares producer identities rather than counts, producer replacement during draining is also caught by the negative control `bugAdmitAfterProducerSwapWhileDraining`.
- In PartitionHub, a new consumer that arrives after upstream completion but before existing consumers finish draining does not receive `Completed` upstream (`Hub.scala:1370-1381` enqueues only to existing consumers). To avoid requiring completion behavior not present upstream, `hub.qnt` omits registration during that window (`pClosed != 1` in `partitionRegister*`) and completes registrations immediately only after the hub stops.
- `QueueSource.fail()` does not resolve pending offers (`pendingOffers`, `QueueSource.scala:184-186`). To avoid requiring behavior absent upstream, `queueStopResolvesInbox` covers only the unprocessed inbox, while pending offer resolution is required only on the cancellation path (`:191-195`). What receivers observe when Rust drops a pending promise is decided as an MBT observation in the stage 8C implementation PR that adds `QueueSource` and `bounded_queue` MBT replay.

---

## 3. Stage 8A measured verification record (Apalache 48 s ceiling and negative control mutants)

All 6 specs were checked with `quint typecheck`, `quint test`, and `quint run --invariant=invariant --max-steps=20 --max-samples=10000` through `heavy-queue run`. Apalache was run via `heavy-queue run --kind apalache -- timeout 300 quint verify --max-steps=6 --invariant=invariant` and `--step=mutantStep` (quint 0.35.0).

| `.qnt` spec | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache mutant (`--step=mutantStep`) | Violated invariant and counterexample state |
|---|---:|---:|---:|---|
| `kill_switch.qnt` | 15 passing | `[ok]` 4.22s (wall 4.59s) | `[violation]` 3.47s (wall 3.85s) | `bugLateMaterializeRuns` violates `signaledRunningFlowIsNotified` at State 2 |
| `hub.qnt` | 24 passing | `[ok]` 37.22s (wall 37.88s) | `[violation]` 11.12s (wall 13.03s) | `bugStopLeavesQueuedRegister` violates `mergeStopCancelsProducers` at State 2 |
| `bounded_queue.qnt` | 22 passing | `[ok]` 19.48s (wall 20.06s) | `[violation]` 5.20s (wall 5.79s) | `bugOfferKeepsNeedsActivation` violates `boundedNoLostWakeup` at State 3 |
| `sink_queue.qnt` | 12 passing | `[ok]` 4.21s (wall 4.62s) | `[violation]` 3.70s (wall 4.13s) | `bugPushIgnoresWaitingPull` violates `waitingPullOnlyWhenEmpty` at State 3 |
| `monitor_watch_termination.qnt` | 14 passing | `[ok]` 3.74s (wall 4.29s) | `[violation]` 3.35s (wall 3.73s) | `bugAbruptLeavesWatchPending` violates `watchMatchesPhase` at State 1 |
| `switch_map.qnt` | 13 passing | `[ok]` 3.73s (wall 4.09s) | `[violation]` 3.54s (wall 3.93s) | `bugSwitchKeepsPrevious` violates `singleLiveSubstream` at State 2 |

- All 6 specs pass `quint run --invariant=invariant --max-steps=20 --max-samples=10000` with `[ok]`, and every run name ends with `Test` (required by `scripts/quint-check-specs.sh`).
- The longest run is `hub.qnt` at 37.88s wall-clock time, staying within the 48s ceiling. Adding PartitionHub normal completion and element accounting (`partitionElementsAccounted`) made it heavier than the initial stage 8A draft (16.73s).
- In `quint-verify/*.json` (`full_timeout_sec: 90`), `hub.json` uses `full_max_steps: 6` while the other 5 specs use 8 (matching stage 6A). Because `hub.qnt` hit the 300s timeout at `--max-steps=8`, it is set to 6 steps like the other 25 specs so it stays under 90s in the PR full frame (`scripts/quint_full_frame.py`). Measuring heavier specs at `--max-steps=8` gave `[ok]` in 59.47s for `bounded_queue.qnt` and 7.16s for `kill_switch.qnt`.

---

## 4. Handoff targets for `fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`, 6 modules, 19 theorems)

Pure decision logic from the `pure def` definitions and invariants of stage 8A `.qnt` specs is extracted into `fraktor-stream-kernel-domain` in stage 8B and later implementation PRs, with Lean 4 proofs (zero `sorry`, verified under `heavy-queue run --kind lean`) included in the same PR.

| Module | Source `.qnt` | Stage | Theorems | Main theorem targets |
|---|---|---|---:|---|
| `queue_config` | `bounded_queue.qnt` (`validBoundedBufferSize`, `validMaxConcurrentOffers`), `sink_queue.qnt` (`validMaxConcurrentPulls`, `validInputBufferMax`) | Stage 8C (§6) | 4 | Each configuration value is accepted only when greater than or equal to 1 |
| `termination_signal` | `kill_switch.qnt` (`applySignal`, `signalFirstWins`) | Stage 8B | 4 (§6) | Only the first `try_complete` takes effect; subsequent calls leave the value unchanged; a listener created later receives the existing result |
| `queue_offer_decision` | `bounded_queue.qnt` (`processOffer`, `queuePendingOnlyWhenFull`, `queueOffersAccounted`, `qDroppedRes`) | Stage 8C | 3 | Pending occurs only when the buffer is full; the `Fail` strategy never pends; an offer while `terminating` resolves as `Dropped` (`QueueSource.scala:128-129`; `processOffer` records it in `qDroppedRes`, checked by `queueOffersAccounted` and `queueOfferWhileTerminatingDroppedTest`) |
| `hub_policy` | `hub.qnt` (`mergeBufferFull`, `partitionDemandThreshold`, `partitionDrops`, `minActive`) | Stage 8D | 4 | Limit 0 means unbounded; threshold is `ceil(n/2)` and is at least 1 when `n >= 1`; negative indices are dropped; head never passes any active consumer position |
| `stream_termination` | `monitor_watch_termination.qnt` (`terminate`, `monitorMatchesPhase`, `watchMatchesPhase`) | Stage 8E | 3 | Mapping from termination kind to monitor state; mapping from termination kind to future result; once set, the result is never overwritten |
| `switch_generation` | `switch_map.qnt` (`singleLiveSubstream`, `noStaleEmission`) | Stage 8F | 2 | Events from non-current generations are dropped; a switch leaves exactly one current generation |

### 4.1 Out-of-Lean classification (strict 4 categories)

- Category 1 (concurrency, locking, and async callbacks): Extracting and delivering the `TerminationSignal` listener list, MergeHub `AbstractNodeQueue` and `needWakeup`, BroadcastHub and PartitionHub `AtomicReference` CAS, and BoundedSourceQueue `NeedsActivation` CAS. These are verified by `kill_switch.qnt`, `hub.qnt`, `bounded_queue.qnt`, and MBT. Pure decisions that can be factored out of locks are listed in the §4 table.
- Category 4 (thin delegation with no new decision logic): DSL wiring for `Flow.monitor`, `Flow.watchTermination`, `Source.queue`, and `Sink.queue`, and the materialized value of `SharedKillSwitch.flow`.
- Category 3: Stage 8A changes themselves (specs, documentation, Quint definitions, and registration JSON files).

---

## 5. MBT replay shape and phased PR handoff order

Each `.qnt` spec maps 1:1 to an MBT test. Each implementation PR replays positive witnesses and negative controls in `crates/fraktor-stream-kernel/tests/<domain>_mbt_test.rs::<domain>_runs_replay_on_interpreter` and removes `selection_tracking_issue: 1896` from the matching `mbt-replays/stream-*.json` in the same PR.

1. **Stage 8A (scope of this design)**: 6-domain spec chain, 6 `.qnt` files, 6 `quint-verify/*.json` files, and 6 `mbt-replays/stream-*.json` files (`selection_tracking_issue: 1896`). No production code.
2. **Stage 8B**: `KillSwitch` (`UniqueKillSwitch`, `SharedKillSwitch`, `TerminationSignal`), `domain::termination_signal`, `kill_switch` MBT replay and negative controls, and `FlowKillSwitchSpec` port (implemented; see §6).
3. **Stage 8C**: `BoundedSourceQueue`, `Source.queue`, and `Sink.queue`, `domain::queue_config` and `domain::queue_offer_decision`, `bounded_queue` and `sink_queue` MBT replays, and ports of `BoundedSourceQueueSpec`, `QueueSourceSpec`, and `QueueSinkSpec`.
4. **Stage 8D**: `MergeHub`, `BroadcastHub`, and `PartitionHub`, `domain::hub_policy`, `hub` MBT replay, and `HubSpec` port. The §2.13 requirement that replacing CAS ordering with locks preserves observable order is verified in this PR by replaying `hub.qnt` runs in Rust.
5. **Stage 8E**: `Flow.monitor` and `Flow.watchTermination`, `domain::stream_termination`, `monitor_watch_termination` MBT replay, and ports of `FlowMonitorSpec` and `FlowWatchTerminationSpec`.
6. **Stage 8F (after stage 7 `#1895` SubFlow foundation)**: `switchMap`, `domain::switch_generation`, `switch_map` MBT replay, `FlowSwitchSpec` port, and verification that zero `selection_tracking_issue` entries remain so `#1896` can be closed.

---

## 6. Stage 8B implementation record (KillSwitch)

Stage 8B implemented the KillSwitch vertical slice from item 2 of §5. `domain::queue_config` was moved to stage 8C because stage 8B production code does not use queue configuration values, and proving unused code here would verify dead code; it will land in the same PR as `Source.queue` and `Sink.queue`.

- **Production code**: Placed `KillSwitch`, `KillSwitches` (`single`, `shared`), `UniqueKillSwitch`, `SharedKillSwitch`, `TerminationSignal`, and `KillSwitchFlow` in `fraktor_stream_kernel::kernel::flow_control`. `TerminationSignal` stores the outcome and listener list inside a single `LockCell`, decides the outcome and extracts listeners under the lock, and invokes each listener callback outside the lock (§2.12). Outcome resolution delegates to `fraktor_stream_kernel_domain::termination_signal::TerminationState`.
- **Async callback**: Uses the canonical `kernel::stage::AsyncCallback<KillSwitchOutcome>` introduced in stage 6B-2 (`#2533`), created via `StageLogic::async_callback` and passed to `TerminationSignal` as a listener. `invoke` only enqueues onto the interpreter's async input queue, and the interpreter owner (`LinearStreamProbe::run_async_inputs` in tests) executes it via `GraphInterpreter::run_async_inputs`. The callback handle holds a `Weak` reference, so queued inputs are discarded without running once the stage stops. The custom inbox and `run_async_callbacks` originally carried by stage 8B were removed under the 4-stage `AsyncCallback` unification (6B-2 -> 8B -> 9B-1 -> 7B-1).
- **Lean 4**: Added 4 theorems in `tools/lean/StreamStage8` (extracted via Charon and Aeneas): `first_signal_sets_the_result` and `later_signal_changes_nothing` (`applySignal`, `signalFirstWins`), plus `listener_after_signal_receives_it` and `listener_before_signal_is_registered` (`createListener` in `materialize0` and `materialize1`). The third item in §4 ("a listener created later receives the existing result") was split into two theorems covering registered and unregistered listeners.
- **MBT**: `kill_switch_mbt_test.rs` replays 9 positive runs using two `GraphInterpreter` instances for started flows. The fixture drops `lockHeld` and `inCallback` and collapses `reg0` and `reg1` into the count of registered listeners. Five negative controls built from mutated `.qnt` specs are checked by `kill_switch_rejects_broken_modes`, which asserts the first diverging step and value. `keep_dropped_notification` leaves a notification pending for a stopped flow, probing the state immediately before `bugDeliverToStoppedFlowTest`. `bugSecondSignalOverridesTest` is covered by Lean and domain tests, `bugShutdownFailsTest` by positive replay and specs, and `bugDeliverUnderLockTest` by reentrancy tests and `lock-callback`.
- **Drop before start**: Because the earlier model combined stage registration and startup, it could not catch a bug where dropping an unstarted stage left its registration behind (Category 1). This Rust-specific drop path absent from upstream is modeled with `createUnstarted0` (`KillSwitchFlow::create_logic`) and `dropUnstarted0` (`StageLogic` `Drop`). Only the first stage is dropped before start on this path; started flows continue to use `materialize0` and `materialize1`. `registeredListenerHasStage` requires every registered listener to have a backing stage. `unstartedFlowUnregistersOnDropTest` replays the listener count dropping from 1 to 0 while the switch is incomplete, and `keep_unstarted_listener` asserts the first divergence where `dropUnstarted0` leaves the count at 1. The fixture generator also confirms via 20-step, 10,000-sample simulation that this mutation violates the invariant.
- **Spec port**: Ported 16 of 18 cases from `FlowKillSwitchSpec` into `flow_kill_switch_spec.rs`. The upstream `pending` case `use its name on the flows it hands out` remains `#[ignore]`. `provide flows that materialize to its owner KillSwitch` will be ported once flow materialization exposes the shared switch (`#2504`, `GAP-SKS-002`). A test stopping flows through a cloned shared switch is also included.
- **Unported**: `KillSwitches.singleBidi` (`KillSwitch.scala:104-134`) has no upstream spec cases and was not included in this stage.
