/-
Proofs about `CellPlace` (`crates/actor/domain/src/dispatch/mailbox/cell_place.rs`, #3870), against
the Spec translated from `isLive`, `cutsOff`, `closes` and `goesOn` of
`crates/actor/kernel/specs/impl/actor_liveness_impl.qnt`, and its invariants
`anOpenMailboxMeansLive`, `codeRunsInALiveActor` and `anEndIsFinal`:

| what holds | item of the model | theorem |
|---|---|---|
| `has_ended` is the denial of `isLive` | `isLive` | `has_ended_refines` |
| `cut_off` is a forced end | `cutsOff` | `cut_off_refines` |
| `cut_off` of a closed mailbox changes nothing | `cutsOff` | `cut_off_again_changes_nothing` |
| `end_run` is the end of a run | `closes`, `goesOn` | `end_run_refines` |
| an actor with an open mailbox lives | `anOpenMailboxMeansLive` | `an_open_mailbox_means_live` |
| a forced end does not end an actor in a run | `codeRunsInALiveActor` | `a_run_that_is_cut_off_lives` |
| a forced end ends every other actor | `cutsOff` | `cut_off_ends_unless_a_run_has_it` |
| the end of the run ends the actor | `whoIsToldFindsItEnded` | `the_end_of_a_run_ends_the_actor` |
| no steps take an end back | `anEndIsFinal` | `an_end_is_final` |

They hold for each of the five places. `an_end_is_final` holds for every list of steps.
-/
import CellPlace.Funs
import CellPlace.Spec

namespace CellPlace.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain CellPlace.Spec

abbrev Place := dispatch.mailbox.cell_place.CellPlace

/-- Abstraction from the extracted `CellPlace` to `Spec.Actor`. -/
def absPlace : Place → Actor
  | .Parked => ⟨.mailbox, false⟩
  | .Borrowed => ⟨.mailbox, false⟩
  | .Out => ⟨.run, false⟩
  | .CutOff => ⟨.run, true⟩
  | .Ended => ⟨.nobody, true⟩

/- Informal: case split on the five places. -/
theorem has_ended_refines (place : Place) :
    ∃ ended,
      dispatch.mailbox.cell_place.CellPlace.has_ended place = ok ended ∧
      (ended = true ↔ ¬ (absPlace place).IsLive) := by
  cases place <;> exact ⟨_, rfl, by simp [absPlace, Actor.IsLive, Actor.isInARun]⟩

/- Informal: case split on the five places. -/
theorem cut_off_refines (place : Place) :
    ∃ next,
      dispatch.mailbox.cell_place.CellPlace.cut_off place = ok next ∧
      absPlace next = (absPlace place).cutsOff := by
  cases place <;> exact ⟨_, rfl, rfl⟩

/- Informal: only `CutOff` and `Ended` have a closed mailbox, and each stays as it is. -/
theorem cut_off_again_changes_nothing (place : Place)
    (closed : (absPlace place).mailboxClosed = true) :
    dispatch.mailbox.cell_place.CellPlace.cut_off place = ok place := by
  cases place <;> first | rfl | simp [absPlace] at closed

/- Informal: case split on the five places. -/
theorem end_run_refines (place : Place) :
    ∃ next,
      dispatch.mailbox.cell_place.CellPlace.end_run place = ok next ∧
      absPlace next = (absPlace place).endsItsRun := by
  cases place <;> exact ⟨_, rfl, rfl⟩

/- Informal: `Ended` is the only place that has ended, and its mailbox is closed. -/
theorem an_open_mailbox_means_live (place : Place)
    (opened : (absPlace place).mailboxClosed = false) :
    dispatch.mailbox.cell_place.CellPlace.has_ended place = ok false := by
  cases place <;> first | rfl | simp [absPlace] at opened

/- Informal: `Out` and `CutOff` are the places in a run, and both go to `CutOff`. -/
theorem a_run_that_is_cut_off_lives (place : Place) (inRun : (absPlace place).isInARun) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.cut_off place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok false := by
  cases place <;>
    first
    | (simp [absPlace, Actor.isInARun] at inRun; done)
    | simp [dispatch.mailbox.cell_place.CellPlace.cut_off,
        dispatch.mailbox.cell_place.CellPlace.has_ended]

/- Informal: the three other places go to `Ended`. -/
theorem cut_off_ends_unless_a_run_has_it (place : Place) (noRun : ¬ (absPlace place).isInARun) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.cut_off place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok true := by
  cases place <;>
    first
    | (simp [absPlace, Actor.isInARun] at noRun; done)
    | simp [dispatch.mailbox.cell_place.CellPlace.cut_off,
        dispatch.mailbox.cell_place.CellPlace.has_ended]

/- Informal: `Out` and `CutOff` both go to `Ended`. -/
theorem the_end_of_a_run_ends_the_actor (place : Place) (inRun : (absPlace place).isInARun) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.end_run place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok true := by
  cases place <;>
    first
    | (simp [absPlace, Actor.isInARun] at inRun; done)
    | simp [dispatch.mailbox.cell_place.CellPlace.end_run,
        dispatch.mailbox.cell_place.CellPlace.has_ended]

/-- What can still happen to the slot of a closed mailbox. -/
inductive Step where
  | cutOff
  | endRun

def Step.take : Step → Place → Result Place
  | .cutOff => dispatch.mailbox.cell_place.CellPlace.cut_off
  | .endRun => dispatch.mailbox.cell_place.CellPlace.end_run

/-- Takes the steps one after the other. -/
def takeAll : List Step → Place → Result Place
  | [], place => ok place
  | step :: rest, place => do
    let next ← step.take place
    takeAll rest next

/- Informal: both steps leave `Ended` as it is. Induction on the list. -/
theorem no_step_leaves_the_end (steps : List Step) : takeAll steps .Ended = ok .Ended := by
  induction steps with
  | nil => rfl
  | cons step rest ih =>
    cases step <;>
      simp [takeAll, Step.take, dispatch.mailbox.cell_place.CellPlace.cut_off,
        dispatch.mailbox.cell_place.CellPlace.end_run, ih]

/- Informal: `Ended` is the only place that has ended, and no step leaves it. -/
theorem an_end_is_final (place : Place) (steps : List Step)
    (ended : dispatch.mailbox.cell_place.CellPlace.has_ended place = ok true) :
    (do
      let last ← takeAll steps place
      dispatch.mailbox.cell_place.CellPlace.has_ended last) = ok true := by
  cases place <;>
    first
    | (simp [dispatch.mailbox.cell_place.CellPlace.has_ended] at ended; done)
    | simp [no_step_leaves_the_end, dispatch.mailbox.cell_place.CellPlace.has_ended]

end CellPlace.Proofs
