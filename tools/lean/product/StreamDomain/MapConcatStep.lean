import StreamDomain.Funs

/-
What `mapConcat` does next, proved for every state of its iterator and its ports and every outcome of a supervision
strategy.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `demand_goes_to_the_iterator_first` | `crates/stream/kernel/specs/interface/map_concat_contract.qnt` | `expanded`, `wentOn` |
| `completion_waits_for_the_iterator` | `crates/stream/kernel/specs/interface/map_concat_contract.qnt` | `expanded`, `senderCompletes`, `nothingIsLeftToWaitFor` |
| `only_stop_fails_the_stage` | `crates/stream/kernel/specs/interface/map_concat_contract.qnt` | `failed`, `onlyStopFails` |
| `failure_goes_on_with_the_upstream` | `crates/stream/kernel/specs/interface/map_concat_contract.qnt` | `failed`, `demandReachesTheSender` |
| `pull_needs_an_open_idle_inlet` | `crates/stream/kernel/specs/interface/map_concat_contract.qnt` | `wentOn` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev MapConcatStep := operators.map_concat_step.MapConcatStep

/- Informal: `if (hasNext) push(...) else if (isClosed(in)) completeStage() else pull(in)`
(`MapConcat.scala:61-67`). A demand never fails the stage and is never left without an answer. -/
theorem demand_goes_to_the_iterator_first (hasNext closed : Bool) :
    ∃ step, operators.map_concat_step.MapConcatStep.on_demand hasNext closed = ok step ∧
      (step = .PushNext ↔ hasNext = true) ∧
      (step = .Complete ↔ hasNext = false ∧ closed = true) ∧
      (step = .Pull ↔ hasNext = false ∧ closed = false) ∧
      step ≠ .Fail ∧ step ≠ .Wait := by
  cases hasNext <;> cases closed <;> simp [operators.map_concat_step.MapConcatStep.on_demand]

/- Informal: with a closed upstream the stage completes exactly when the iterator has nothing left, behind a push
(`MapConcat.scala:63-65`) and when upstream finishes (line 82). Otherwise the next demand finds the rest. -/
theorem completion_waits_for_the_iterator (hasNext : Bool) :
    ∃ step, operators.map_concat_step.MapConcatStep.behind_closed_upstream hasNext = ok step ∧
      (step = .Complete ↔ hasNext = false) ∧ (step = .Wait ↔ hasNext = true) := by
  cases hasNext <;> simp [operators.map_concat_step.MapConcatStep.behind_closed_upstream]

/- Informal: `case Supervision.Stop => failStage(ex)` (`MapConcat.scala:73`), and no other directive fails the
stage, whatever the state of the inlet is. -/
theorem only_stop_fails_the_stage (directive : supervision.supervision_directive.SupervisionDirective)
    (closed pulled : Bool) :
    ∃ outcome step, supervision.supervision_outcome.SupervisionOutcome.resolve directive = ok outcome ∧
      operators.map_concat_step.MapConcatStep.after_failure outcome closed pulled = ok step ∧
      (step = .Fail ↔ directive = .Stop) := by
  cases directive <;> cases closed <;> cases pulled <;>
    simp [supervision.supervision_outcome.SupervisionOutcome.resolve,
      operators.map_concat_step.MapConcatStep.after_failure]

/- Informal: `case _ => if (isClosed(in)) completeStage() else if (!hasBeenPulled(in)) pull(in)`
(`MapConcat.scala:74-76`). `Resume` and `Restart` do the same, and neither pushes. -/
theorem failure_goes_on_with_the_upstream (directive : supervision.supervision_directive.SupervisionDirective)
    (closed pulled : Bool) (hgoes : directive ≠ .Stop) :
    ∃ outcome step, supervision.supervision_outcome.SupervisionOutcome.resolve directive = ok outcome ∧
      operators.map_concat_step.MapConcatStep.after_failure outcome closed pulled = ok step ∧
      (step = .Complete ↔ closed = true) ∧
      (step = .Pull ↔ closed = false ∧ pulled = false) ∧
      (step = .Wait ↔ closed = false ∧ pulled = true) ∧ step ≠ .PushNext := by
  cases directive <;> cases closed <;> cases pulled <;>
    simp_all [supervision.supervision_outcome.SupervisionOutcome.resolve,
      operators.map_concat_step.MapConcatStep.after_failure]

/- Informal: `pull(in)` is an error on a closed inlet and on one that has been pulled (`GraphStage.scala:735-752`).
The stage pulls only an open inlet, and after a failure only one without a demand. -/
theorem pull_needs_an_open_idle_inlet (hasNext closed pulled : Bool) (outcome : supervision.supervision_outcome.SupervisionOutcome) :
    (operators.map_concat_step.MapConcatStep.on_demand hasNext closed = ok .Pull → closed = false) ∧
      (operators.map_concat_step.MapConcatStep.after_failure outcome closed pulled = ok .Pull →
        closed = false ∧ pulled = false) := by
  cases hasNext <;> cases closed <;> cases pulled <;> cases outcome <;>
    simp [operators.map_concat_step.MapConcatStep.on_demand,
      operators.map_concat_step.MapConcatStep.after_failure]

end StreamDomain.Proofs
