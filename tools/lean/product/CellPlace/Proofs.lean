/-
Proofs about `CellPlace` (`crates/actor/domain/src/dispatch/mailbox/cell_place.rs`, #3870), against
the Spec translated from `isLive`, `cutsOff`, `givesUpStart`, `closes` and `goesOn` of
`crates/actor/kernel/specs/impl/actor_liveness_impl.qnt`, and its invariants
`anOpenMailboxMeansLive`, `codeRunsInALiveActor`, `whoIsToldFindsItEnded` and `anEndIsFinal`:

| what holds | item of the model | theorem |
|---|---|---|
| `has_ended` is the denial of `isLive` | `isLive` | `has_ended_refines` |
| `cut_off` is a forced end | `cutsOff` | `cut_off_refines` |
| `cut_off` of a closed mailbox changes nothing | `cutsOff` | `cut_off_again_changes_nothing` |
| `close` gives up a start | `givesUpStart` | `close_refines_a_start_that_is_given_up` |
| `close` in the actor's own run ends it | `closes` | `close_refines_the_end_of_a_run` |
| `end_run` is the end of a run | `closes`, `goesOn` | `end_run_refines` |
| an actor with an open mailbox lives | `anOpenMailboxMeansLive` | `an_open_mailbox_means_live` |
| a forced end does not end an actor in a run | `codeRunsInALiveActor` | `a_run_that_is_cut_off_lives` |
| a forced end ends every other actor | `cutsOff` | `cut_off_ends_unless_a_run_has_it` |
| an end that is told ends every actor | `whoIsToldFindsItEnded` | `an_end_that_is_told_ends_the_actor` |
| the end of the run ends the actor | `whoIsToldFindsItEnded` | `the_end_of_a_run_ends_the_actor` |
| no steps take an end back | `anEndIsFinal` | `an_end_is_final` |

They hold for each of the five places, and for every actor that a place stands for. `Ended` stands
for more than one: an actor that no run has, and one whose start was given up while a run has it.
`an_end_is_final` holds for every list of steps.
-/
import CellPlace.Funs
import CellPlace.Spec

namespace CellPlace.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain CellPlace.Spec

abbrev Place := dispatch.mailbox.cell_place.CellPlace

/-- Whether the extracted `CellPlace` stands for an actor of the Spec. -/
def StandsFor : Place → Actor → Prop
  | .Parked, a => a = ⟨.mailbox, false, false⟩
  | .Borrowed, a => a = ⟨.mailbox, false, false⟩
  | .Out, a => a = ⟨.run, false, false⟩
  | .CutOff, a => a = ⟨.run, true, false⟩
  | .Ended, a => a.mailboxClosed = true ∧ (a.holder = .nobody ∨ (a.holder = .run ∧ a.givenUp = true))

/- Informal: case split on the five places, and on what `Ended` stands for. -/
theorem has_ended_refines (place : Place) (a : Actor) (stands : StandsFor place a) :
    ∃ ended,
      dispatch.mailbox.cell_place.CellPlace.has_ended place = ok ended ∧
      (ended = true ↔ ¬ a.IsLive) := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;> refine ⟨_, rfl, ?_⟩ <;> cases holder <;> cases closed <;> cases givenUp <;>
    simp_all [StandsFor, Actor.IsLive, Actor.isInARun]

/- Informal: case split on the five places, and on what `Ended` stands for. -/
theorem cut_off_refines (place : Place) (a : Actor) (stands : StandsFor place a) :
    ∃ next,
      dispatch.mailbox.cell_place.CellPlace.cut_off place = ok next ∧ StandsFor next a.cutsOff := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;> refine ⟨_, rfl, ?_⟩ <;> cases holder <;> cases closed <;> cases givenUp <;>
    simp_all [StandsFor, Actor.cutsOff, Actor.holderAfterClose]

/- Informal: only `CutOff` and `Ended` have a closed mailbox, and each stays as it is. -/
theorem cut_off_again_changes_nothing (place : Place) (a : Actor) (stands : StandsFor place a)
    (closed : a.mailboxClosed = true) :
    dispatch.mailbox.cell_place.CellPlace.cut_off place = ok place := by
  cases place <;> first | rfl | (subst stands; simp at closed)

/- Informal: every place goes to `Ended`, which stands for an actor whose start was given up, in a
run or not. -/
theorem close_refines_a_start_that_is_given_up (place : Place) (a : Actor)
    (stands : StandsFor place a) :
    ∃ next,
      dispatch.mailbox.cell_place.CellPlace.close place = ok next ∧
      StandsFor next a.givesUpStart := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;> refine ⟨_, rfl, ?_⟩ <;> cases holder <;> cases closed <;> cases givenUp <;>
    simp_all [StandsFor, Actor.givesUpStart, Actor.holderAfterClose]

/- Informal: every place goes to `Ended`, which stands for an actor that no run has. -/
theorem close_refines_the_end_of_a_run (place : Place) (a : Actor) (stands : StandsFor place a)
    (inRun : a.isInARun) :
    ∃ next,
      dispatch.mailbox.cell_place.CellPlace.close place = ok next ∧ StandsFor next a.endsItsRun := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;> refine ⟨_, rfl, ?_⟩ <;> cases holder <;> cases closed <;> cases givenUp <;>
    simp_all [StandsFor, Actor.endsItsRun, Actor.isInARun]

/- Informal: case split on the five places, and on what `Ended` stands for. -/
theorem end_run_refines (place : Place) (a : Actor) (stands : StandsFor place a) :
    ∃ next,
      dispatch.mailbox.cell_place.CellPlace.end_run place = ok next ∧ StandsFor next a.endsItsRun := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;> refine ⟨_, rfl, ?_⟩ <;> cases holder <;> cases closed <;> cases givenUp <;>
    simp_all [StandsFor, Actor.endsItsRun]

/- Informal: `Ended` is the only place that has ended, and its mailbox is closed. -/
theorem an_open_mailbox_means_live (place : Place) (a : Actor) (stands : StandsFor place a)
    (opened : a.mailboxClosed = false) :
    dispatch.mailbox.cell_place.CellPlace.has_ended place = ok false := by
  cases place <;> first | rfl | (have closed := stands.1; simp [opened] at closed)

/- Informal: an actor in a run whose start was not given up is at `Out` or `CutOff`, and both go to
`CutOff`. -/
theorem a_run_that_is_cut_off_lives (place : Place) (a : Actor) (stands : StandsFor place a)
    (inRun : a.isInARun) (started : a.givenUp = false) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.cut_off place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok false := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;>
    simp_all [StandsFor, Actor.isInARun, dispatch.mailbox.cell_place.CellPlace.cut_off,
      dispatch.mailbox.cell_place.CellPlace.has_ended]

/- Informal: the three other places go to `Ended`. -/
theorem cut_off_ends_unless_a_run_has_it (place : Place) (a : Actor) (stands : StandsFor place a)
    (noRun : ¬ a.isInARun) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.cut_off place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok true := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;>
    simp_all [StandsFor, Actor.isInARun, dispatch.mailbox.cell_place.CellPlace.cut_off,
      dispatch.mailbox.cell_place.CellPlace.has_ended]

/- Informal: each of the five places goes to `Ended`, also the two in a run. -/
theorem an_end_that_is_told_ends_the_actor (place : Place) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.close place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok true := by
  cases place <;>
    simp [dispatch.mailbox.cell_place.CellPlace.close,
      dispatch.mailbox.cell_place.CellPlace.has_ended]

/- Informal: `Out`, `CutOff` and `Ended` all go to `Ended`. -/
theorem the_end_of_a_run_ends_the_actor (place : Place) (a : Actor) (stands : StandsFor place a)
    (inRun : a.isInARun) :
    (do
      let next ← dispatch.mailbox.cell_place.CellPlace.end_run place
      dispatch.mailbox.cell_place.CellPlace.has_ended next) = ok true := by
  obtain ⟨holder, closed, givenUp⟩ := a
  cases place <;>
    simp_all [StandsFor, Actor.isInARun, dispatch.mailbox.cell_place.CellPlace.end_run,
      dispatch.mailbox.cell_place.CellPlace.has_ended]

/-- What can still happen to the slot of a closed mailbox. -/
inductive Step where
  | close
  | cutOff
  | endRun

def Step.take : Step → Place → Result Place
  | .close => dispatch.mailbox.cell_place.CellPlace.close
  | .cutOff => dispatch.mailbox.cell_place.CellPlace.cut_off
  | .endRun => dispatch.mailbox.cell_place.CellPlace.end_run

/-- Takes the steps one after the other. -/
def takeAll : List Step → Place → Result Place
  | [], place => ok place
  | step :: rest, place => do
    let next ← step.take place
    takeAll rest next

/- Informal: each step leaves `Ended` as it is. Induction on the list. -/
theorem no_step_leaves_the_end (steps : List Step) : takeAll steps .Ended = ok .Ended := by
  induction steps with
  | nil => rfl
  | cons step rest ih =>
    cases step <;>
      simp [takeAll, Step.take, dispatch.mailbox.cell_place.CellPlace.close,
        dispatch.mailbox.cell_place.CellPlace.cut_off,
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
