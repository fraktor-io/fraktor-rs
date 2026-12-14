# Stream stage 4 verification design and handoff contract (#1889, #1842)

English | [日本語](stream-stage4-verification-design.ja.md)

- **Target issue**: `#1889` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 4)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope of this PR (stage 4A)**: 6 forward specification chain domains (`specs/requirements/{supervision_recovery,cancellation_lifecycle,rate_buffer_ops,window_limit_ops,linear_transform_fold,basic_sources_sinks}/`), 6 clean-room Quint specs (`crates/fraktor-stream-kernel/specs/*.qnt`), 6 `quint-verify/*.json` files, and 6 `mbt-replays/stream-*.json` files (`selection_tracking_issue: 1889`). No production code is included.

---

## 1. 6-domain forward specification chain and 57-spec allocation

| # | Domain (`domain_code`) | `.qnt` | Assigned specs | Snapshot extracted cases (linked / gaps) | Primary GAP tracking issues |
|---:|---|---|---:|---|---|
| 1 | `supervision_recovery` (`SSR`) | `supervision_recovery.qnt` | 7 | 71 (60 / 11) | `#1893` (`Source.future`), `#1889` (`Source.fromJavaStream` JVM-specific) |
| 2 | `cancellation_lifecycle` (`SCL`) | `cancellation_lifecycle.qnt` | 4 | 17 (17 / 0) | `#1896` (`CancellationStrategySpec:145` `SharedKillSwitch`) |
| 3 | `rate_buffer_ops` (`SRB`) | `rate_buffer_ops.qnt` | 6 | 64 (64 / 0) | - |
| 4 | `window_limit_ops` (`SWL`) | `window_limit_ops.qnt` | 12 | 65 (65 / 0) | - |
| 5 | `linear_transform_fold` (`SLT`) | `linear_transform_fold.qnt` | 15 | 141 (139 / 2) | `#1893` (`FlowCompileSpec:32`), `#1895` (`FlowSpec:296` `splitWhen`/`groupBy`) |
| 6 | `basic_sources_sinks` (`SBS`) | `basic_sources_sinks.qnt` | 13 | 174 (140 / 34) | `#1896` (`Source.queue`), `#1893` (`Source.future`), `#1891` (`Source.combine`/`ZipN`) |
| - | **Total** | **6 specs** | **57** | **532 (485 / 47)** | 100% of all 57 specs assigned to `ledger.nodes` |

> *(Note: 11 cases in `CancellationStrategySpec.scala` are helper-generated, so `trace_snapshot.py` static extraction counts them as 0. The `ledger/nodes.yaml` total is 542 cases, and the `stream_inventory.py` static count is 543 cases.)*

---

## 2. Apalache measurements and negative controls for the 6 clean-room Quint specs

All 6 specs are registered with `max_steps = 6`, `timeout_sec = 48` (`full_max_steps = 8`, `full_timeout_sec = 90`), and verified with `quint typecheck`, `quint test`, Apalache main verification, and Apalache mutant verification.

| `.qnt` | `quint test` | Apalache main check (`max_steps = 6`) | Apalache negative-control mutant |
|---|---|---|---|
| `supervision_recovery.qnt` | 11 passing | `[ok]` 4,104ms (4s) | `+bugRecoverWithExceedsBudget` -> `[violation]` 3,394ms |
| `cancellation_lifecycle.qnt` | 8 passing | `[ok]` 3,255ms (4s) | `+bugPropagateFailureCompletesOnError` -> `[violation]` 3,292ms |
| `rate_buffer_ops.qnt` | 8 passing | `[ok]` 3,592ms (5s) | `+bugBackpressurePullsWhenFull` -> `[violation]` 3,690ms |
| `window_limit_ops.qnt` | 13 passing | `[ok]` 3,689ms (4s) | `+bugLimitAllowsExceedingMax` -> `[violation]` 3,690ms |
| `linear_transform_fold.qnt` | 13 passing | `[ok]` 3,276ms (4s) | `+bugReduceCompletesEmpty` -> `[violation]` 3,574ms |
| `basic_sources_sinks.qnt` | 15 passing | `[ok]` 3,242ms (4s) | `+bugHeadCompletesOnEmpty` -> `[violation]` 3,627ms |

---

## 3. Handoff contract for `fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`, 18 theorems)

Without duplicating stage 1 proofs (`CancellationStrategyKind::resolve`, the 3 theorems at `tools/lean/StreamDomain/Proofs.lean:20-22`, and `SupervisionDirective`), stages 4B to 4D add the following 4 modules and 18 theorems to `fraktor-stream-kernel-domain` (`no_std`, zero external dependencies).

1. **`supervision` extension (stage 4B, 6 theorems)**: `SupervisionDirective::decide_transition` (3 theorems for `Stop`/`Resume`/`Restart`), `RecoverWithBudget` (2 theorems for unlimited and limit-reached), `CancelCauseKind::is_normal_cancellation` (1 theorem).
2. **`buffering` (stage 4C, 5 theorems)**: `BufferOverflowPolicy::decide` (3 theorems for `Fail`, `Backpressure`, `Drop*`), `BatchBudget` (2 theorems for `DeferToPending` and `flush_and_reseed`).
3. **`windowing` (stage 4D, 4 theorems)**: `GroupedWeightedBudget` (2 theorems for non-positive rejection and threshold flush), `SlidingWindowRule::should_flush_on_complete` (1 theorem), `LimitBudget::consume` (1 theorem).
4. **`slicing` (stage 4D, 3 theorems)**: `TakeCounter` (2 theorems for immediate completion at 0 and completion on final element), `TakeLastWindow::record_push` (1 theorem for capacity bound invariance).

**Out of Lean scope (strict 4-category policy)**: user closures, `Decider`, `PartialFunction`, and generic element storage (Category 3: dynamic dispatch / generic element movement); `ExecutionHost::catch`, `AfterDelay` timers, `RecoverWith` `SubSinkInlet`, and `MaybeSource` external `Promise` (Category 1: interior mutability / Category 4: concurrency, time, and actor lifecycle). These are verified via the corresponding `.qnt` specs, MBT replays, and upstream specs.

---

## 4. `std` panic/Decider vs. `no_std` + `try_*` `Result` extensions (design §2.3)

- Default APIs (`map`, `filter`, `fold`, `scan`, `stateful_map`, and similar) preserve Apache Pekko v2.0.0-compatible signatures. Under `std`, panics are caught through `fraktor_actor_port::execution_host().catch` (`crates/fraktor-actor-port/src/host.rs:51`) and routed to `decider` (verified by `FlowSupervisionSpec`).
- `Result` extension APIs (`try_map`, `try_filter`, `try_fold`, `try_scan`, and similar) route `Err(e)` through the same `decider` path in both `std` and `no_std`, sharing one internal stage type (zero compatibility shims, zero `cfg(feature = "std")`, zero `parking_lot`, zero `syn-check: allow`).
- Panic handling for default APIs under `no_std` (option N1 / N2) awaits owner approval, so `docs/pekko-differences.md` is left untouched.

---

## 5. Stage 4A -> 4B-4F implementation PR plan

| PR | Target domains | Specs | Lean 4 theorems | MBT replays (removing `selection_tracking_issue: 1889`) |
|---|---|---:|---:|---|
| **Stage 4A (this PR)** | All 6 domains (spec chain, Quint, registrations only) | 0 *(57 assigned)* | 0 *(plan finalized)* | 6 registered (tracking `#1889`) |
| **Stage 4B** | `SSR` + `SCL` | 11 | 6 | `stream-supervision-recovery`, `stream-cancellation-lifecycle` |
| **Stage 4C** | `SRB` | 6 | 5 | `stream-rate-buffer-ops` (parallelizable with 4D/4E) |
| **Stage 4D** | `SWL` | 12 | 7 | `stream-window-limit-ops` (parallelizable with 4C/4E) |
| **Stage 4E** | `SLT` | 15 | 0 *(reused)* | `stream-linear-transform-fold` (parallelizable with 4C/4D) |
| **Stage 4F** | `SBS` | 13 | *(completed in 4D)* | `stream-basic-sources-sinks` (completes stage 4 integration) |
