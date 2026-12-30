import StreamDomain.Funs

/-
# The decisions of `statefulMapConcat`

The theorems cover every answer of `hasNext`, an open and an ended upstream, and every directive of the
supervision (`Ops.scala:2567-2615` of Apache Pekko v2.0.0).

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `a_demand_drains_the_iterator` | `crates/stream/kernel/specs/interface/stateful_map_concat_contract.qnt` | `pushPull`, `pushPullBehindTheEnd`, `nothingIsLeftAtTheCompletion` |
| `the_end_is_reached_once_nothing_is_left` | `crates/stream/kernel/specs/interface/stateful_map_concat_contract.qnt` | `nothingIsLeftAtTheCompletion`, `aCompletionFollowsTheSender` |
| `a_demand_reaches_an_open_upstream` | `crates/stream/kernel/specs/interface/stateful_map_concat_contract.qnt` | `aDemandReachesTheSender` |
| `only_a_stop_fails` | `crates/stream/kernel/specs/interface/stateful_map_concat_contract.qnt` | `aStopFails`, `supervised`, `supervisedBehindTheEnd` |
| `only_a_restart_before_the_end_forgets` | `crates/stream/kernel/specs/interface/stateful_map_concat_contract.qnt` | `aRestartForgets`, `aResumeKeepsTheCount`, `supervised`, `supervisedBehindTheEnd` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain
open stateful_map_concat.stateful_map_concat_recovery stateful_map_concat.stateful_map_concat_step

/-- Serves one demand after the other from an iterator with `left` elements, until a demand finds none.
Returns the number of pushes and the step that ends them. -/
def drain (ended : Bool) : Nat → Result (Nat × StatefulMapConcatStep)
  | 0 => do
    let step ← StatefulMapConcatStep.on_demand false ended
    ok (0, step)
  | left + 1 => do
    let step ← StatefulMapConcatStep.on_demand true ended
    match step with
    | .Push => do
      let next ← StatefulMapConcatStep.after_push (decide (0 < left)) ended
      match next with
      | .Wait => do
        let (pushes, last) ← drain ended left
        ok (pushes + 1, last)
      | next => ok (1, next)
    | step => ok (0, step)

/- Informal: `pushPull` pushes while `hasNext`, and then pulls an open inlet or asks for the last elements
behind a closed one (`Ops.scala:2567-2577`). No length of the iterator loses an element. -/
theorem a_demand_drains_the_iterator (ended : Bool) (left : Nat) :
    drain ended left = ok (left, if ended then .Finish else .Pull) := by
  induction left with
  | zero => cases ended <;> simp [drain, StatefulMapConcatStep.on_demand]
  | succ left ih =>
    cases ended <;> cases left <;>
      (rw [drain]; simp [StatefulMapConcatStep.on_demand, StatefulMapConcatStep.after_push, ih])

/- Informal: the last elements come only behind the end of the upstream, with nothing left of the iterator
(`Ops.scala:2574-2577`, `2595`). -/
theorem the_end_is_reached_once_nothing_is_left (hasNext ended : Bool) :
    (StatefulMapConcatStep.on_demand hasNext ended = ok .Finish ↔ hasNext = false ∧ ended = true) ∧
      (StatefulMapConcatStep.after_push hasNext ended = ok .Finish ↔ hasNext = false ∧ ended = true) ∧
        (StatefulMapConcatStep.on_upstream_finish hasNext = ok .Finish ↔ hasNext = false) := by
  cases hasNext <;> cases ended <;>
    simp [StatefulMapConcatStep.on_demand, StatefulMapConcatStep.after_push,
      StatefulMapConcatStep.on_upstream_finish]

/- Informal: `else if (!isClosed(in)) pull(in)` (`Ops.scala:2575-2576`). -/
theorem a_demand_reaches_an_open_upstream (hasNext ended : Bool) :
    StatefulMapConcatStep.on_demand hasNext ended = ok .Pull ↔ hasNext = false ∧ ended = false := by
  cases hasNext <;> cases ended <;> simp [StatefulMapConcatStep.on_demand]

/- Informal: `case Supervision.Stop => failStage(ex)` (`Ops.scala:2604`), whether the upstream has ended or
not, and no other directive fails the stage. -/
theorem only_a_stop_fails (directive : supervision.supervision_directive.SupervisionDirective)
    (ended : Bool) : StatefulMapConcatRecovery.resolve directive ended = ok .Fail ↔ directive = .Stop := by
  cases directive <;> cases ended <;> simp [StatefulMapConcatRecovery.resolve]

/- Informal: `restartState()` runs under `Restart` with an open inlet alone. A closed one leads to the last
elements of the accumulator that is there, under `Resume` and `Restart` alike (`Ops.scala:2605-2614`). -/
theorem only_a_restart_before_the_end_forgets
    (directive : supervision.supervision_directive.SupervisionDirective) (ended : Bool) :
    (StatefulMapConcatRecovery.resolve directive ended = ok .Restart ↔ directive = .Restart ∧ ended = false) ∧
      (StatefulMapConcatRecovery.resolve directive ended = ok .Resume ↔ directive = .Resume ∧ ended = false) ∧
        (StatefulMapConcatRecovery.resolve directive ended = ok .Finish ↔ directive ≠ .Stop ∧ ended = true) := by
  cases directive <;> cases ended <;> simp [StatefulMapConcatRecovery.resolve]

end StreamDomain.Proofs
