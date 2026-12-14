# Stream stage 7 verification design: forward spec chain, clean-room Quint, MBT, and Lean 4 handoff contract (#1895)

English | [日本語](stream-stage7-verification-design.ja.md)

- **Target issue**: `#1895` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 7)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 7A (4-domain forward spec chain, 4 clean-room Quint specs, `quint-verify/*.json`, `mbt-replays/stream-*.json`) to stages 7B to 7E (implementation, Lean 4 proofs, MBT, and Pekko spec ports).

---

## 1. 4-domain split and 12 specs (100% assigned)

| # | Domain | `domain_code` | `.qnt` (`crates/fraktor-stream-kernel/specs/`) | `mbt-replays/` | Primary specs | Extracted cases |
|---:|---|---|---|---:|---:|---|
| 1 | `substream_lifecycle` | `SSU` | `substream_lifecycle.qnt` | `stream-substream-lifecycle.json` | 2 | 7 |
| 2 | `substream_groupby_split` | `SGS` | `substream_groupby_split.qnt` | `stream-substream-groupby-split.json` | 3 | 47 |
| 3 | `substream_flatten_concat` | `SFC` | `substream_flatten_concat.qnt` | `stream-substream-flatten-concat.json` | 5 | 54 |
| 4 | `substream_prefix_tail` | `SPT` | `substream_prefix_tail.qnt` | `stream-substream-prefix-tail.json` | 2 | 51 |
| - | **Total** | - | **4 `.qnt` files** | **4 entries (`selection_tracking_issue: 1895`)** | **12** | **159** |

- Assigned spec breakdown (primary-verified against Pekko v2.0.0):
  - `SSU`: `SubInletOutletSpec.scala` (4; note: 4 `SubSinkInlet` cases using `in new TestSetup {` at L112/122/132/142 are tracked separately in the shared `trace_snapshot.py` tool), `SubstreamSubscriptionTimeoutSpec.scala` (3)
  - `SGS`: `FlowGroupBySpec.scala` (23), `FlowSplitWhenSpec.scala` (13; 1 double-materialize case is owned by `SSU` and tracked only under `GAP-SGS-001`), `FlowSplitAfterSpec.scala` (11)
  - `SFC`: `FlowConcatAllSpec.scala` (9), `FlowConcatAllLazySpec.scala` (6), `FlowFlatMapConcatParallelismSpec.scala` (9), `FlowFlattenMergeSpec.scala` (26), `FlowMergeAllSpec.scala` (4)
  - `SPT`: `FlowPrefixAndTailSpec.scala` (16), `FlowFlatMapPrefixSpec.scala` (35)
- All 12 specs and 159 extracted cases are 100% assigned across the 4 domains (zero findings from `requirements_trace.py check --all`).

---

## 2. Incorporating the 3 Rust-specific abnormal transition aspects (owner-approved 2026-12-10)

All 4 `.qnt` specs include state transitions, invariants, and negative controls for the 3 abnormal transition aspects below alongside the normal paths.

| Spec | (1) `in-flight` / `deferred` between `pop` and completion | (2) Unexecuted `Drop` after enqueue (shutdown / cancel / abort) | (3) Callback reentrancy |
|---|---|---|---|
| `substream_lifecycle.qnt` | Pending `RequestOne`/`Cancel` before `SubSink` materialization, retained `inFlightCallbacks`, and late subscription `subSourceMaterializeAfterTimeout` after timeout | `parentStageTerminateClosesChildren` closes all child ports and drains pending work (negative control: `bugParentStopLeaksChild`) | `reentrantCallbackCloseOutlet` closes inside a handler and checks actual delivery counter `deliveredWhileClosedCount == 0` (negative control: `bugDeliverCallbackAfterClose`) |
| `substream_groupby_split.qnt` | Two-slot ownership (`sub0`/`sub1`, `nextElemOwner`) retains held elements and undelivered first elements even when another substream cancels (negative control: `bugCompleteDroppingFirstPush`) | `onUpstreamFailureAbort` and `substreamCancelOrTimeout` release all active substreams (negative control: `bugAbortLeaksActiveSubstream`) | Checks reentrant duplicate pull via actual demand flag `parentInPulled` and overlap counter `parentPullOverlapCount == 0` (negative control: `bugReentrantDoublePull`) |
| `substream_flatten_concat.qnt` | Explicit 2-slot FIFO (`slot0`/`slot1`) checks `F1 -> F2 -> S3` head order and `outOfOrderEmitCount == 0` on actual state (negative control: `bugConcatEmitsOutOfOrder`) | Distinguishes normal failure `stopOrFailCancelsAllInflight` from unexecuted Drop `dropQueuedInflightOnCancel` and checks full slot release (negative control: `bugStopLeaksInflight`) | Checks reentrant double push via actual demand state `downstreamAvailable` and `pushWithoutDemandCount == 0` (negative control: `bugReentrantDoublePush`) |
| `substream_prefix_tail.qnt` | Applies `deferredDownstreamCancel` to the output side only, keeping input execution isolated and preserving nested output on empty input (negative control: `bugDropDeferredCancelOnMaterialize`) | Separates `onUpstreamFailure` (`NeverMaterialized`) from `abruptTerminatePostStop` (`AbruptStageTermination`) and checks `matPromise` resolution (negative control: `bugStopLeavesMatPromisePending`) | Checks double materialization prevention via `reentrantCallbackAfterMaterialize` and actual count `matCount <= 1` (negative control: `bugReentrantDoubleMaterialize`) |

---

## 3. Handoff targets for `fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`, 4 modules, 16 theorems)

Although the initial draft of `docs/design/stream-port-plan.md` listed no Lean targets for stage 7, under the 2026-12-08 and 2026-12-10 owner policy (extract pure state transitions, bound checks, and boundary conditions into `*-domain` and prove them in Lean 4), stages 7B to 7E implement and prove the following 4 modules and 16 theorems.

| Module | Source `.qnt` | Stage | Theorems | Main theorem targets |
|---|---|---|---:|---|
| `substream_state` | `substream_lifecycle.qnt` | Stage 7B | 4 | `Cancel` overrides pending `RequestOne`, `Cancel` idempotence, duplicate `RequestOne` rejection, first-terminal-wins on `SubSource` |
| `groupby_budget` | `substream_groupby_split.qnt` | Stage 7C | 4 | `maxSubstreams >= 1`, `active + closed <= maxSubstreams` preservation, suppressing closed-key consumption when non-recreatable, `closed` non-increasing on recreation |
| `flatten_budget` | `substream_flatten_concat.qnt` | Stage 7D | 4 | `breadth/parallelism >= 1`, active source count bound, resuming pull when removing at `active == cap`, completion equivalence `upstreamClosed && active == 0` |
| `prefix_counter` | `substream_prefix_tail.qnt` | Stage 7E | 4 | Negative clamping in `PrefixAndTail`, negative rejection in `FlatMapPrefix`, non-negative monotonic decrease of remaining prefix count, early-cancel propagation policy branch |

- **Out-of-Lean classification for stage 7A**: strict Category 3 (specs, documentation, and Quint definitions only; no production Rust code changes).
- **Out-of-Lean boundaries for stages 7B to 7E (strict 4-category policy)**: in-island child shell registration in `subFusingMaterializer` and concurrent `AsyncCallback` delivery (Categories 1, 4), real timer firing in `TimerGraphStageLogic` (Category 4), and generic type wiring and user closures in `SubFlow` (Categories 3, 4).

---

## 4. Phased PR handoff order (stage 7A -> stages 7B to 7E)

Each implementation PR (stages 7B to 7E) removes `selection_tracking_issue: 1895` from its corresponding `mbt-replays/stream-*.json` in the same PR where its MBT replay becomes selected by CI, landing Lean 4 theorems (`sorry 0`) and ported Pekko specs together.

1. **Stage 7A (covered by this design)**: 4-domain spec chain (`specs/requirements/<domain>/` x 5), 4 `.qnt` specs, 4 `quint-verify/*.json`, and 4 `mbt-replays/stream-*.json` (`selection_tracking_issue: 1895`). No production code.
2. **Stage 7B**: `SubSink`, `SubSource`, `SubSinkInlet`, `SubSourceOutlet`, in-island child shell registration in `subFusingMaterializer`, `SSU` (2 specs), `domain::substream_state` (4 theorems), `SSU` MBT replay and negative controls, and removing `selection_tracking_issue` from `stream-substream-lifecycle.json`.
3. **Stage 7C (parallelizable after 7B)**: `SubFlow`, `GroupBy`, `SplitWhen`, `SplitAfter`, `SGS` (3 specs), `domain::groupby_budget` (4 theorems), `SGS` MBT replay and negative controls, and removing `selection_tracking_issue` from `stream-substream-groupby-split.json`.
4. **Stage 7D (parallelizable after 7B)**: `FlattenMerge`, `FlattenConcat`, `concatAllLazy`, `mergeAll`, `SFC` (5 specs), `domain::flatten_budget` (4 theorems), `SFC` MBT replay and negative controls, and removing `selection_tracking_issue` from `stream-substream-flatten-concat.json`.
5. **Stage 7E (parallelizable after 7B)**: `PrefixAndTail`, `FlatMapPrefix`, `SPT` (2 specs), `domain::prefix_counter` (4 theorems), `SPT` MBT replay and negative controls, removing `selection_tracking_issue` from `stream-substream-prefix-tail.json`, and verifying `#1895` completion.

---

## 5. Stage 7A verification measurements (Apalache 48s budget and negative-control mutants)

All 4 specs were measured with `heavy-queue run --kind apalache` running `quint verify --max-steps=6 --invariant=invariant` and `--step=mutantStep` (Apalache 0.56.1). Every spec completed in 1 to 5 seconds, well under the 48s limit, and every mutant produced `[violation]`.

| `.qnt` spec | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache mutant (`--step=mutantStep`) | Violated invariant and counterexample step |
|---|---:|---:|---:|---|
| `substream_lifecycle.qnt` | 8 passing | `[ok]` 1.01s (wall 1.70s) | `[violation]` 0.53s (wall 1.06s) | `bugParentStopLeaksChild` -> `parentTerminationClosesAllChildren` violated at State 1 |
| `substream_groupby_split.qnt` | 10 passing | `[ok]` 4.99s (wall 5.59s) | `[violation]` 5.55s (wall 6.31s) | `bugExceedMaxSubstreams` -> `budgetNeverExceeded` violated at State 3 |
| `substream_flatten_concat.qnt` | 9 passing | `[ok]` 4.12s (wall 4.69s) | `[violation]` 3.96s (wall 4.52s) | `bugStopLeaksInflight` -> `stopDrainsAllInflightSources` violated at State 2 |
| `substream_prefix_tail.qnt` | 12 passing | `[ok]` 5.14s (wall 5.70s) | `[violation]` 3.91s (wall 4.44s) | `bugStopLeavesMatPromisePending` -> `matPromiseResolvedOnFlatMapStop` violated at State 2 |
