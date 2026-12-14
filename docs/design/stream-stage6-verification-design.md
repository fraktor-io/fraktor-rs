# Stream stage 6 verification design: forward spec chain, clean-room Quint, MBT, and Lean 4 handoff contract (#1893)

English | [日本語](stream-stage6-verification-design.ja.md)

- **Target issue**: `#1893` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 6)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 6A (6-domain forward spec chain, 6 clean-room Quint specs, `quint-verify/*.json`, `mbt-replays/stream-*.json`) to stages 6B to 6G (implementation, Lean 4 proofs, MBT, and Pekko spec ports).

---

## 1. 6-domain split and 34 specs (100% assigned)

| # | Domain | `domain_code` | `.qnt` (`crates/fraktor-stream-kernel/specs/`) | `mbt-replays/` | Primary specs | Static cases |
|---:|---|---|---|---:|---:|---|
| 1 | `async_callback_map` | `SAM` | `async_callback_map.qnt` | `stream-async-callback-map.json` | 7 | 132 |
| 2 | `lazy_future_unfold` | `SLF` | `lazy_future_unfold.qnt` | `stream-lazy-future-unfold.json` | 10 | 162 |
| 3 | `stream_timers_timeout` | `STT` | `stream_timers_timeout.qnt` | `stream-timers-timeout.json` | 9 | 108 |
| 4 | `throttle_token_bucket` | `STH` | `throttle_token_bucket.qnt` | `stream-throttle-token-bucket.json` | 2 | 38 |
| 5 | `restart_retry_backoff` | `SRR` | `restart_retry_backoff.qnt` | `stream-restart-retry-backoff.json` | 2 | 63 |
| 6 | `with_context_propagation` | `SWC` | `with_context_propagation.qnt` | `stream-with-context-propagation.json` | 4 | 40 |
| - | **Total** | - | **6 `.qnt` files** | **6 entries (`selection_tracking_issue: 1893`)** | **34** | **543** |

- All 34 specs have status `unported` in `ledger/nodes.yaml` (`test_cases_approx` total 477; 4 files are scheduled for recount under `#1846`).
- Upstream `pending`/`ignore` has only 1 entry: `TimeoutsSpec.scala:476` (`pendingUntilFixed`, `GAP-STT-002`).
- Cross-stage and external issue GAP dependencies: stage 5 `#1891` (`GraphDSL`, `Broadcast`, `Unzip`, `Zip`), stage 7 `#1895` (`groupBy`), stage 8 `#1896` (`KillSwitch`), stage 9 `#1898` (`log`, `EventFilter`), and actor issues `#1748` (`RetrySupport::calculate_delay`) and `#1226` (`Scheduler` port unification).

---

## 2. Reusing existing `fraktor-actor-kernel` assets without duplication

1. **Direct reuse of `TokenBucket<C: Clock>`**: `crates/fraktor-actor-kernel/src/kernel/timing/token_bucket/token_bucket_value.rs` already provides an implemented, MBT-verified, Lean-proved `TokenBucket`. `Throttle` in `fraktor-stream-kernel` reuses it directly without duplicating the algorithm. `fraktor-stream-kernel-domain::throttle` focuses on stream-specific `ThrottleConfig` validation (`cost > 0`, `per > 0`, `per >= cost`, `AutomaticMaximumBurst`, `Enforcing` constraints) and `Shaping`/`Enforcing` decisions.
2. **Unified `Clock` and `Scheduler`**: inject `fraktor_actor_port::Clock` and `fraktor_actor_kernel::Scheduler` through `Materializer` to support both `no_std + alloc` and deterministic `ManualScheduler` tests (zero `#[cfg(feature = "std")]`, zero `parking_lot`, and zero `syn-check: allow` in `fraktor-stream-kernel`).
3. **`RestartWindow` vs. `RestartHistory`**: `RestartWithBackoffLogic.maxRestartsReached()` (`RestartFlow.scala:305-328`) updates `resetDeadline = maxRestartsWithin.fromNow` in `onTimer` and resets when the deadline expires. Because its semantics differ from `fraktor-actor-kernel-domain::supervision::RestartHistory` (`ChildRestartStats`), it is implemented and proved as a distinct `RestartWindow` type.

---

## 3. Handoff targets for `fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`, 5 modules, 20 theorems)

| Module | Source `.qnt` | Stage | Theorems | Main theorem targets |
|---|---|---|---:|---|
| `async_slots` | `async_callback_map.qnt` | Stage 6B | 4 | `parallelism >= 1`, `in_flight <= capacity`, no emission while head is incomplete, single-call decider caching |
| `timer_gen` | `stream_timers_timeout.qnt` | Stage 6B/6C | 5 | Cancelled/stale generation never fires, empty group never emits, threshold flush, `DelayOverflowStrategy::Fail` boundary |
| `throttle` | `throttle_token_bucket.qnt` | Stage 6D | 4 | Rate validation, `AutomaticMaximumBurst >= 1`, `Enforcing` deficit failure, deferring upstream completion while timer is active |
| `restart_backoff` | `restart_retry_backoff.qnt` | Stage 6F | 4 | Deadline expiry reset, unlimited bound, no restart when stopping or at max restarts, `retry_no <= max_retries` |
| `lazy_resource` | `lazy_future_unfold.qnt` | Stage 6E | 3 | Cancel before trigger -> `NeverMaterialized`, suppressing `close` during async read, `close` idempotence |

- **Out of Lean scope (strict 4-category policy)**: `ConcurrentAsyncCallback` locking and concurrent delivery (Categories 1, 4), `Future` polling and `TaskSpawner` (Categories 3, 4), real-time `Scheduler` firing (Category 4), random jitter in `RetrySupport::calculate_delay` (Category 4), dynamic `SubSinkInlet`/`SubSourceOutlet` creation (Category 4), and generic element storage with user closures (Category 3).

---

## 4. Phased PR handoff order (stage 6A -> stages 6B to 6G)

Per `docs/design/stream-port-plan.md` §4.6, **each implementation PR (stages 6B to 6G) removes `selection_tracking_issue` from its corresponding `mbt-replays/stream-*.json` in the same PR where the new MBT replay becomes selected by CI**.

1. **Stage 6A (covered by this design)**: 6-domain spec chain (`specs/requirements/<domain>/` x 5), 6 `.qnt` specs, 6 `quint-verify/*.json`, and 6 `mbt-replays/stream-*.json` (`selection_tracking_issue: 1893`). No production code.
2. **Stage 6B**: `AsyncCallback` + `Future` bridge + `TimerGraphStageLogic` foundation + `SAM` (7 specs) + `GraphStageTimersSpec` (1 spec), `domain::async_slots` + `domain::timer_gen` (6 theorems), `SAM` MBT replay and negative controls, and removing `selection_tracking_issue` from `mbt-replays/stream-async-callback-map.json`.
3. **Stage 6C (parallelizable)**: remaining 8 `STT` specs, `domain::timer_gen` extensions (3 theorems), `STT` MBT replay and negative controls, and removing `selection_tracking_issue` from `mbt-replays/stream-timers-timeout.json`.
4. **Stage 6D (parallelizable)**: `STH` (`FlowThrottleSpec`), `domain::throttle` (4 theorems), reuse of existing `TokenBucket`, `STH` MBT replay and negative controls, and removing `selection_tracking_issue` from `mbt-replays/stream-throttle-token-bucket.json`.
5. **Stage 6E (parallelizable)**: `SLF` (10 specs), `domain::lazy_resource` (3 theorems), `SLF` MBT replay and negative controls, and removing `selection_tracking_issue` from `mbt-replays/stream-lazy-future-unfold.json`.
6. **Stage 6F (parallelizable, depends on `#1748`)**: `SRR` (2 specs), `domain::restart_backoff` (4 theorems), `SRR` MBT replay and negative controls, and removing `selection_tracking_issue` from `mbt-replays/stream-restart-retry-backoff.json`.
7. **Stage 6G**: `SWC` (4 specs) + `FlowWithContextThrottleSpec`, `SWC` MBT replay and negative controls, removing `selection_tracking_issue` from `mbt-replays/stream-with-context-propagation.json`, and final verification of zero remaining `selection_tracking_issue` entries and `#1893` completion.

---

## 5. Stage 6A verification measurements (Apalache 48s budget and negative-control mutants)

All 6 specs were measured with `heavy-queue run --kind apalache` running `quint verify --max-steps=6 --invariant=invariant` and `--step=mutantStep` (Apalache 0.56.1).

| `.qnt` spec | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache mutant (`--step=mutantStep`) | Violated invariant and counterexample step |
|---|---:|---:|---:|---|
| `async_callback_map.qnt` | 10 passing | `[ok]` 3.89s (wall 4.35s) | `[violation]` 3.82s (wall 4.32s) | `bugExceedParallelism` -> `inFlightLeqParallelism` violated at State 3 |
| `lazy_future_unfold.qnt` | 7 passing | `[ok]` 3.21s (wall 3.55s) | `[violation]` 3.15s (wall 3.47s) | `bugEagerCreateInLazySource` -> `factoryNeverCalledBeforeTrigger` violated at State 1 |
| `stream_timers_timeout.qnt` | 7 passing | `[ok]` 3.31s (wall 3.65s) | `[violation]` 3.34s (wall 3.68s) | `bugAcceptStaleTimerGen` -> `staleOrCancelledGenNeverFires` violated at State 3 |
| `throttle_token_bucket.qnt` | 6 passing | `[ok]` 3.23s (wall 3.56s) | `[violation]` 3.25s (wall 3.59s) | `bugEnforcingDelaysInsteadOfFail` -> `enforcingFailsOnDeficit` violated at State 4 |
| `restart_retry_backoff.qnt` | 6 passing | `[ok]` 3.35s (wall 3.72s) | `[violation]` 3.33s (wall 3.68s) | `bugRestartAfterMaxReached` -> `restartCountNeverExceedsMax` violated at State 4 |
| `with_context_propagation.qnt` | 6 passing | `[ok]` 3.10s (wall 3.45s) | `[violation]` 3.07s (wall 3.37s) | `bugSwapCtxBetweenElements` -> `ctxPreservedAcrossMapAndFilter` violated at State 1 |
