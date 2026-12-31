# Proving FSM termination and transition decisions in Lean 4 (#1705)

English | [日本語](README.ja.md)

This target proves in Lean 4 that the pure decision functions in `crates/actor/domain/src/fsm/` (`FsmTerminationDecision::decide`, `FsmTransitionDecision::decide`, `FsmMachineState::terminate`, and `FsmMachineState::make_transition`) satisfy the Quint models `crates/actor/kernel/specs/interface/fsm_termination_contract.qnt` (5 invariants and 6 transitions) and `crates/actor/kernel/specs/interface/fsm_transition_contract.qnt` (category P: 4 invariants and 4 transitions).

Asynchronous `Terminated` notification races to stop listeners (category M) are handled by Quint and MBT, and are out of scope here.

## Structure

| File | Contents |
|---|---|
| `Spec.lean` | Specification and invariants translated from `fsm_termination.qnt` and `fsm_transition.qnt` (category P) |
| `Proofs.lean` | Refinement and invariant-preservation proofs against `RestartHistory.Funs` extracted by Aeneas from `fraktor-actor-domain` (with a mapping table to Quint items at the top) |
| `Axioms.lean` | Axiom check for all theorems (`propext`, `Classical.choice`, and `Quot.sound` only) |
| `mutants.py` | Negative control that breaks one place at a time in the Rust decision logic or `Spec` to confirm that the proofs fail |

## Running

Locally, run only extraction regeneration (#632). PR CI (`lean-verify.yml`) runs proof and axiom checks once the PR is Ready. The first block below is for reference only; do not run it locally.

```sh
# Run by CI (reference only; do not run locally)
tools/lean/scripts/build.sh lake build FsmTransition
tools/lean/scripts/build.sh lake env lean FsmTransition/Axioms.lean
```

Run `mutants.py` only when you want to verify the negative controls. It runs inside the `tools/lean/scripts/build.sh` lock.

```sh
tools/lean/scripts/build.sh run python3 tools/lean/product/FsmTransition/mutants.py
```
