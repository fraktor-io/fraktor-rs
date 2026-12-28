/-
Proofs about `EffectPlan` and `SideEffectOutcome` (`crates/persistence-typed/domain/src/durable_state/`,
#950) against the Spec translated from
`crates/persistence-typed/kernel/specs/interface/durable_state_behavior_contract.qnt`:

| `.qnt` | theorem |
|---|---|
| `write`, `delete`, `arrive` | `a_plan_makes_the_store_call_and_disposes_of_the_command` |
| `sideEffectsRunOnceTheStoreHasTheState` | `side_effects_wait_only_for_persist_and_delete` |
| `confirmed` | `the_outcome_is_the_behavior_after_all_side_effects` |
| `aStopOutlivesLaterSideEffects` | `a_stop_outlives_later_side_effects` |

The theorems hold for every type of state, every effect, and every list of side effects.
-/
import DurableStateEffect.Funs
import DurableStateEffect.Spec

namespace DurableStateEffect.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_typed_domain
open durable_state.primary_effect durable_state.effect_plan durable_state.store_operation
open durable_state.command_disposition durable_state.side_effect_outcome
open event_sourcing.effect_bridge.side_effect_kind

/-- The effect of the Spec that an effect of the code stands for. -/
def primaryOf {S : Type _} : PrimaryEffect S → Spec.Primary S
  | .Persist state => .persist state
  | .Delete => .delete
  | .PersistNothing => .none
  | .Unhandled => .unhandled
  | .Stash => .stash

/-- The store call of the Spec that an operation stands for. -/
def callOf {S : Type _} : StoreOperation S → Option (Spec.Call S)
  | .Nothing => none
  | .Upsert state => some (.upsert state)
  | .Delete => some .delete

/-- What a disposition means for the command. -/
def fateOf : CommandDisposition → Spec.Fate
  | .Consumed => .used
  | .Unhandled => .eventStream
  | .Stashed => .userStash

/-- The step of the Spec that a side effect stands for. -/
def stepOf {F : Type _} : SideEffectKind F → Spec.Step
  | .Callback _ | .Reply _ => .callback
  | .UnstashAll => .unstashAll
  | .Stop => .stop

/-- The outcome that the host has after all of `steps`. -/
def outcomeOf {F : Type _} (steps : List (SideEffectKind F)) : Result SideEffectOutcome :=
  steps.foldlM SideEffectOutcome.after SideEffectOutcome.NONE

/- Informal: each effect makes the store call of `applyEffects`, with the state that the handler gave,
and sends the command where `applyEffects` does (`Running.scala:237-262`). -/
theorem a_plan_makes_the_store_call_and_disposes_of_the_command {S : Type _}
    (effect : PrimaryEffect S) :
    EffectPlan.of effect ⦃ plan =>
      callOf plan.store = Spec.call (primaryOf effect) ∧
      fateOf plan.command = Spec.fate (primaryOf effect) ⦄ := by
  cases effect <;> simp [EffectPlan.of, callOf, fateOf, primaryOf, Spec.call, Spec.fate]

/- Informal: the side effects run at once unless the effect persists or deletes
(`Running.scala:212,222,246,255,259`). -/
theorem side_effects_wait_only_for_persist_and_delete {S : Type _} (effect : PrimaryEffect S) :
    EffectPlan.of effect ⦃ plan =>
      plan.store ≠ .Nothing ↔ (∃ state, effect = .Persist state) ∨ effect = .Delete ⦄ := by
  cases effect <;> simp [EffectPlan.of]

theorem fold_after {F : Type _} (steps : List (SideEffectKind F)) (behavior : Spec.Next)
    (start : SideEffectOutcome) (hstart : start.stops = true ↔ behavior = .stopped) :
    steps.foldlM SideEffectOutcome.after start ⦃ outcome =>
      (outcome.stops = true ↔
        (steps.map stepOf).foldl Spec.applySideEffect behavior = .stopped) ∧
      (outcome.unstashes = true ↔
        start.unstashes = true ∨ Spec.Step.unstashAll ∈ steps.map stepOf) ⦄ := by
  induction steps generalizing behavior start with
  | nil =>
    change Result.ok start ⦃ _ ⦄
    simp [hstart]
  | cons step steps ih =>
    cases step with
    | Callback run =>
      simpa [SideEffectOutcome.after, stepOf, Spec.applySideEffect] using ih behavior start hstart
    | Reply run =>
      simpa [SideEffectOutcome.after, stepOf, Spec.applySideEffect] using ih behavior start hstart
    | UnstashAll =>
      simpa [SideEffectOutcome.after, stepOf, Spec.applySideEffect] using
        ih behavior { start with unstashes := true } hstart
    | Stop =>
      simpa [SideEffectOutcome.after, stepOf, Spec.applySideEffect] using
        ih .stopped { start with stops := true } (by simp)

/- Informal: the host stops exactly when `applySideEffects` ends with `Behaviors.stopped`, and
unstashes exactly when `unstashAll` was called (`Running.scala:374-407`). -/
theorem the_outcome_is_the_behavior_after_all_side_effects {F : Type _}
    (steps : List (SideEffectKind F)) :
    outcomeOf steps ⦃ outcome =>
      (outcome.stops = true ↔ Spec.applySideEffects (steps.map stepOf) = .stopped) ∧
      (outcome.unstashes = true ↔ Spec.Step.unstashAll ∈ steps.map stepOf) ⦄ := by
  have h := fold_after steps .handlingCommands SideEffectOutcome.NONE
    (by simp [SideEffectOutcome.NONE])
  simpa [outcomeOf, Spec.applySideEffects, SideEffectOutcome.NONE] using h

/- Informal: no callback, reply or unstash behind a stop keeps the actor alive
(`Running.scala:378-383`). -/
theorem a_stop_outlives_later_side_effects {F : Type _} (before later : List (SideEffectKind F)) :
    outcomeOf (before ++ .Stop :: later) ⦃ outcome => outcome.stops = true ⦄ := by
  have stays : ∀ steps : List Spec.Step,
      steps.foldl Spec.applySideEffect .stopped = .stopped := by
    intro steps
    induction steps with
    | nil => rfl
    | cons step steps ih => cases step <;> simpa [Spec.applySideEffect] using ih
  have h := the_outcome_is_the_behavior_after_all_side_effects (before ++ .Stop :: later)
  refine WP.spec_mono h fun outcome houtcome => houtcome.1.mpr ?_
  simp [Spec.applySideEffects, stepOf, Spec.applySideEffect, stays]

end DurableStateEffect.Proofs
