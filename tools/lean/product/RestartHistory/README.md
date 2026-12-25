# Proving supervision restart permission in Lean (#1687)

English | [日本語](README.ja.md)

This target proves that `RestartHistory::request_permission` (`crates/actor/kernel-domain/src/supervision/restart_history.rs`) returns the same answer and transitions to the same state as `requestWith("none", ...)` in the Quint model `crates/actor/bundle/specs/interface/restart_permission_contract.qnt`. The model cites exact lines from Pekko v2.0.0 `FaultHandling.scala:47-86` (`ChildRestartStats.requestRestartPermission`) and is verified with Quint Verify and Rust replay (`restart_permission_mbt_test.rs`). The Rust code lives in `fraktor-actor-kernel-domain`, a zero-dependency crate that holds only decision logic (#1760, owner decision), and Charon translates the entire crate with `--lib`. The kernel only calls the decision logic. The public limit type `RestartLimit` remains in the kernel and holds the domain type `RetryLimit`.

## Contents

| File | Contents |
|---|---|
| `Types.lean`, `Funs.lean`, `*External_Template.lean` | Unedited Aeneas outputs. Regenerate with `extract.sh` |
| `TypesExternal.lean` | `Duration` type. Uses the model in `CoreTime.lean` |
| `FunsExternal.lean` | `PartialEq` model for `Option`. Models for `Duration` `eq`, `partial_cmp`, and `saturating_sub` live in `CoreTime.lean` (written from Rust documentation) |
| `Spec.lean` | Transition (`requestRestartPermission`) and invariants translated from `restart_permission.qnt` |
| `Proofs.lean` | Proofs. Starts with a table mapping `.qnt` names to theorems |
| `Axioms.lean` | Prints the axioms used by theorems. CI fails if any axiom other than `propext`, `Classical.choice`, or `Quot.sound` appears |
| `mutants.py` | Breaks one place at a time in the Rust code or `Spec` to confirm that the proofs fail |

## Preconditions

`request_permission_refines` assumes three preconditions.

- `count` is less than `u32::MAX`. The model counts with unbounded integers, while the code stops at the maximum value.
- `now` is non-zero. The model clock starts at 1.
- Any stored window start is also non-zero (`StartNonZero h`). The theorem preserves this in the next state, so it holds as long as `now` is never 0. A history whose window opened at time 0 does not satisfy this precondition even if the next `now` is non-zero.

The proof holds only when these three preconditions are met. Pekko uses 0 for the window start to mark "no window" (`FaultHandling.scala:73`). Because of this, a window opened at time 0 reopens on the next request in Pekko, whereas in `fraktor` it stays `Some(0)`. A clock can return 0 (a paused test `TokioClock` returns `Duration::ZERO` right after startup; see `crates/actor/adaptor-tokio/src/tokio_clock_test.rs`), so the result can diverge from upstream in that case.

## Running

This target is the `RestartHistory` library in the `tools/lean` Lake project and shares the Aeneas release and Mathlib with the other proofs (setup matches `syn-check/README.md`). Run Lean through `tools/lean/scripts/build.sh`. Every entry point acquires one machine-wide lock on macOS before running (at most one concurrent Lean run per Mac, #1697, #632).

Locally, run only extraction regeneration (#632).

```sh
cd tools/lean
scripts/build.sh run bash product/RestartHistory/extract.sh          # Regenerate extraction (outputs to .extract)
cp product/RestartHistory/.extract/Types.lean product/RestartHistory/.extract/Funs.lean product/RestartHistory/
```

Draft PR CI (`lean-verify.yml`) runs proof and axiom checks. The next block is for reference only; do not run it locally.

```sh
scripts/build.sh lake build RestartHistory
scripts/build.sh lake env lean product/RestartHistory/Axioms.lean
```

Run `mutants.py` only when you want to verify the negative controls (`scripts/build.sh run python3 product/RestartHistory/mutants.py`). Even when invoked directly, `extract.sh` and `mutants.py` acquire the lock through `build.sh`.

## Mutated code and Spec

`python3 mutants.py` re-extracts each of the 9 mutations below (code mutations modify files under `crates/actor/kernel-domain`) and runs `lake build`. Only proof failures in `Proofs.lean` count as `KILLED`. Heartbeat exhaustion is reported as `TIMEOUT`, and errors in generated outputs or models are reported as `BUILD-FAILED`. All 9 mutations result in `KILLED`. The unmodified `control` passes.

| Name | Mutation | Upstream line |
|---|---|---|
| `boundary-exclusive` | Exclude the window boundary (change `<=` to `<`) | 77 |
| `no-reset` | Do not reset the count to 1 after the window expires | 82 |
| `keep-start` | Do not update the window start to `now` after the window expires | 83 |
| `plain-no-count` | Do not count rejected requests when there is a limit without a window (the #485 case) | 59 |
| `zero-allows` | Do not reject when the limit is below 1 | 58 |
| `window-unlimited` | Treat an omitted limit with a window as unlimited instead of 1 | 60 |
| `unlimited-counts` | Count requests when neither a limit nor a window is set | 61 |
| `spec-boundary-exclusive` | Exclude the window boundary on the `Spec` side | 77 |
| `spec-no-reset` | Do not reset the count to 1 after the window expires on the `Spec` side | 82 |

`window-unlimited` previously failed by exhausting heartbeats while unifying `1#u32` and `4294967295#u32`. It now takes the default limit from the goal and fails on the `(1#u32).val = 1` lemma, so it counts as a proof failure.
