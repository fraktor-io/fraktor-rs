/-
Proofs about `TerminationState` and `PayloadVerdict`
(`crates/actor/domain/src/actor_system/termination_state.rs` and `payload_verdict.rs`, #3999),
against the Spec translated from `outcomeAfter`, `driven` and `onlyHandlerPanicFailsTheEnd` of
`crates/actor/kernel/specs/interface/termination_callback_end_contract.qnt`:

| what holds | item of the model | theorem |
|---|---|---|
| a report that fails before the end is kept | `outcomeAfter` | `a_failure_before_the_end_is_kept` |
| the end is kept when no report has failed | `outcomeAfter` | `an_end_without_a_failure_completes` |
| a failed report decides over the end | `outcomeAfter` | `an_end_after_a_failure_fails` |
| whatever comes after the end changes nothing | `driven` | `an_ended_state_is_final` |
| `has_ended` tells a slot with an outcome | `driven` | `has_ended_refines` |
| a step of a slot, in each of the four states | `outcomeAfter`, `driven` | `fail_eq`, `complete_eq`, `fail_keeps` |
| the last failed report decides, whatever came before | `outcomeAfter` | `the_last_failure_decides` |
| an outcome never changes | `driven` | `an_outcome_is_final` |
| every slot holds the value that its state names | `driven` | `every_slot_fits` |
| a value is kept or goes back | (none) | `no_failure_is_lost`, `no_end_is_lost` |
| the last report at which the handler throws | `outcomeAfter` | `last_raised` |
| a chain of reports and its end | `outcomeAfter`, `driven` | `driven_refines` |
| a drive of a system that has ended | `driven` | `a_second_drive_refines` |
| only a handler that throws fails the end | `onlyHandlerPanicFailsTheEnd` | `only_a_handler_panic_fails_the_end` |
| a handler panic that is lost breaks the contract | `bugDriveLosesHandlerPanic` | `refutes_a_lost_handler_panic` |
| so does the first one instead of the last | `bugDriveKeepsFirstHandlerPanic` | `refutes_the_first_handler_panic` |

The theorems about a state hold for each of the four states, and the others for every list of
reports and ends, and for values of any type.

`Slot` is the part of `TerminationSlot`
(`crates/actor/kernel/src/kernel/actor/actor_system/termination/termination_future.rs`) that holds the
values. It is written by hand, as the kernel is not extracted: each step asks the extracted
`TerminationState`, and `store` obeys the `PayloadVerdict` as the `match` of the kernel does. The
replay `termination-callback-end` checks the kernel itself.
-/
import TerminationOutcome.Funs
import TerminationOutcome.Spec

namespace TerminationOutcome.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain TerminationOutcome.Spec

abbrev State := actor_system.termination_state.TerminationState
abbrev Verdict := actor_system.payload_verdict.PayloadVerdict

/-- What is kept, and what goes back, once the holder of the values has obeyed the verdict. -/
def store {α : Type} : Verdict → Option α → α → Option α × Option α
  | .Keep, kept, value => (some value, kept)
  | .HandBack, kept, value => (kept, some value)

/-- The values that the kernel holds beside the state: the end, and the failure of a report. -/
structure Slot (E F : Type) where
  state : State
  ending : Option E
  failure : Option F

/-- What the kernel is told: that the handler threw at a report, or that the system has ended. -/
inductive Event (E F : Type) where
  | failed (failure : F)
  | ended (ending : E)

namespace Slot

variable {E F : Type}

/-- The slot of a system that runs. -/
def new : Slot E F := ⟨.Pending, none, none⟩

/-- A failed report: the next slot, and the failure that goes back. -/
def fail (slot : Slot E F) (failure : F) : Result (Slot E F × Option F) := do
  let (next, verdict) ←
    actor_system.termination_state.TerminationState.report_failed slot.state
  let (kept, back) := store verdict slot.failure failure
  ok (⟨next, slot.ending, kept⟩, back)

/-- The end of the system: the next slot, and the end that goes back. -/
def complete (slot : Slot E F) (ending : E) : Result (Slot E F × Option E) := do
  let (next, verdict) ← actor_system.termination_state.TerminationState.complete slot.state
  let (kept, back) := store verdict slot.ending ending
  ok (⟨next, kept, slot.failure⟩, back)

/-- The slot after the events, one after the other. -/
def after : Slot E F → List (Event E F) → Result (Slot E F)
  | slot, [] => ok slot
  | slot, .failed failure :: events => do
    let (next, _) ← slot.fail failure
    next.after events
  | slot, .ended ending :: events => do
    let (next, _) ← slot.complete ending
    next.after events

/-- What a reader of the slot gets. -/
def outcome (slot : Slot E F) : Option (Except F E) :=
  match slot.state with
  | .Pending | .Failing => none
  | .Completed => slot.ending.map .ok
  | .Failed => slot.failure.map .error

/-- The slot holds the value that its state names, and no value that it does not name. -/
def Fits (slot : Slot E F) : Prop :=
  match slot.state with
  | .Pending => slot.ending = none ∧ slot.failure = none
  | .Failing => slot.ending = none ∧ ∃ failure, slot.failure = some failure
  | .Completed => (∃ ending, slot.ending = some ending) ∧ slot.failure = none
  | .Failed => slot.ending = none ∧ ∃ failure, slot.failure = some failure

end Slot

/-- What the user of a system sees of the outcome in a slot. -/
def absOutcome {E Name : Type} : Option (Except (Source Name) E) → Outcome Name
  | none => .pending
  | some (.ok _) => .completed
  | some (.error source) => .handlerPanic source

/- Informal: case split on the four states; `Completed` and `Failed` have ended. -/
theorem a_failure_before_the_end_is_kept (state : State)
    (running : actor_system.termination_state.TerminationState.has_ended state = ok false) :
    actor_system.termination_state.TerminationState.report_failed state = ok (.Failing, .Keep) := by
  cases state <;> first | rfl | simp [actor_system.termination_state.TerminationState.has_ended] at running

/- Informal: only `Pending` has neither ended nor a failed report. -/
theorem an_end_without_a_failure_completes (state : State) :
    actor_system.termination_state.TerminationState.complete state = ok (.Completed, .Keep) ↔
      state = .Pending := by
  cases state <;>
    simp [actor_system.termination_state.TerminationState.complete]

/- Informal: a state that has not ended is `Failing` exactly after a failed report, and its end
fails and goes back. -/
theorem an_end_after_a_failure_fails (state : State)
    (running : actor_system.termination_state.TerminationState.has_ended state = ok false) :
    actor_system.termination_state.TerminationState.complete state = ok (.Failed, .HandBack) ↔
      state ≠ .Pending := by
  cases state <;>
    first
    | (simp [actor_system.termination_state.TerminationState.has_ended] at running; done)
    | simp [actor_system.termination_state.TerminationState.complete]

/- Informal: case split on the four states; the two that have ended stay and give everything back. -/
theorem an_ended_state_is_final (state : State)
    (ended : actor_system.termination_state.TerminationState.has_ended state = ok true) :
    actor_system.termination_state.TerminationState.report_failed state = ok (state, .HandBack) ∧
      actor_system.termination_state.TerminationState.complete state = ok (state, .HandBack) := by
  cases state <;> first | exact ⟨rfl, rfl⟩ | simp [actor_system.termination_state.TerminationState.has_ended] at ended

/- Informal: case split on the four states; `Fits` gives the value that the two ended ones name. -/
theorem has_ended_refines {E F : Type} (slot : Slot E F) (fits : slot.Fits) :
    ∃ ended,
      actor_system.termination_state.TerminationState.has_ended slot.state = ok ended ∧
      (ended = true ↔ slot.outcome ≠ none) := by
  obtain ⟨state, ending, failure⟩ := slot
  cases state <;> refine ⟨_, rfl, ?_⟩
  · simp [Slot.outcome]
  · simp [Slot.outcome]
  · obtain ⟨⟨_, kept⟩, _⟩ := fits
    simp only at kept
    simp [Slot.outcome, kept]
  · obtain ⟨_, _, kept⟩ := fits
    simp only at kept
    simp [Slot.outcome, kept]

/- Informal: the state gives every value back, and `store` leaves what is kept as it is. -/
theorem an_outcome_is_final {E F : Type} (slot : Slot E F)
    (ended : actor_system.termination_state.TerminationState.has_ended slot.state = ok true)
    (events : List (Event E F)) :
    slot.after events = ok slot := by
  obtain ⟨failedStays, endedStays⟩ := an_ended_state_is_final slot.state ended
  induction events with
  | nil => rfl
  | cons event events ih =>
    cases event with
    | failed failure => simp [Slot.after, Slot.fail, failedStays, store, ih]
    | ended ending => simp [Slot.after, Slot.complete, endedStays, store, ih]

/- Informal: what a failed report does to a slot in each of the four states. -/
theorem fail_eq {E F : Type} (slot : Slot E F) (failure : F) :
    slot.fail failure = ok (match slot.state with
      | .Pending | .Failing => (⟨.Failing, slot.ending, some failure⟩, slot.failure)
      | .Completed | .Failed => (slot, some failure)) := by
  obtain ⟨state, ending, held⟩ := slot
  cases state <;> simp [Slot.fail, actor_system.termination_state.TerminationState.report_failed, store]

/- Informal: what the end does to a slot in each of the four states. -/
theorem complete_eq {E F : Type} (slot : Slot E F) (ending : E) :
    slot.complete ending = ok (match slot.state with
      | .Pending => (⟨.Completed, some ending, slot.failure⟩, slot.ending)
      | .Failing => (⟨.Failed, slot.ending, slot.failure⟩, some ending)
      | .Completed | .Failed => (slot, some ending)) := by
  obtain ⟨state, held, failure⟩ := slot
  cases state <;> simp [Slot.complete, actor_system.termination_state.TerminationState.complete, store]

/- Informal: a slot that has not ended keeps the failure, whatever it held before. -/
theorem fail_keeps {E F : Type} (slot : Slot E F)
    (running : actor_system.termination_state.TerminationState.has_ended slot.state = ok false)
    (failure : F) :
    slot.fail failure = ok (⟨.Failing, slot.ending, some failure⟩, slot.failure) := by
  simp [Slot.fail, a_failure_before_the_end_is_kept slot.state running, store]

/- Informal: by induction on the failures. Each takes the place of the one before it, so the last of
them stands when the end comes, or else the one that the slot held. Without one the end stands. -/
theorem the_last_failure_decides {E F : Type} (slot : Slot E F) (fits : slot.Fits)
    (running : actor_system.termination_state.TerminationState.has_ended slot.state = ok false)
    (failures : List F) (ending : E) :
    ∃ last,
      slot.after (failures.map .failed ++ [.ended ending]) = ok last ∧ last.Fits ∧
      last.outcome = some
        (match (slot.failure.toList ++ failures).getLast? with
          | none => .ok ending
          | some failure => .error failure) := by
  induction failures generalizing slot with
  | nil =>
    obtain ⟨state, kept, failure⟩ := slot
    cases state
    · obtain ⟨noEnd, noFailure⟩ := fits
      simp only at noEnd noFailure
      subst noEnd noFailure
      refine ⟨⟨.Completed, some ending, none⟩, ?_, ⟨⟨ending, rfl⟩, rfl⟩, rfl⟩
      simp [Slot.after, Slot.complete, actor_system.termination_state.TerminationState.complete, store]
    · obtain ⟨noEnd, held, holds⟩ := fits
      simp only at noEnd holds
      subst noEnd holds
      refine ⟨⟨.Failed, none, some held⟩, ?_, ⟨rfl, held, rfl⟩, rfl⟩
      simp [Slot.after, Slot.complete, actor_system.termination_state.TerminationState.complete, store]
    · simp [actor_system.termination_state.TerminationState.has_ended] at running
    · simp [actor_system.termination_state.TerminationState.has_ended] at running
  | cons failure failures ih =>
    have noEnd : slot.ending = none := by
      obtain ⟨state, kept, held⟩ := slot
      cases state
      · exact fits.1
      · exact fits.1
      · simp [actor_system.termination_state.TerminationState.has_ended] at running
      · simp [actor_system.termination_state.TerminationState.has_ended] at running
    obtain ⟨last, steps, lastFits, decides⟩ :=
      ih ⟨.Failing, slot.ending, some failure⟩ ⟨noEnd, failure, rfl⟩ rfl
    have sameLast : (slot.failure.toList ++ failure :: failures).getLast? =
        ((some failure).toList ++ failures).getLast? := by
      simp [List.getLast?_append, List.getLast?_cons]
    refine ⟨last, ?_, lastFits, ?_⟩
    · simpa [Slot.after, fail_keeps slot running failure] using steps
    · rw [sameLast]
      exact decides

/- Informal: each step of each of the four states leads to a slot that fits. -/
theorem every_slot_fits {E F : Type} (slot : Slot E F) (fits : slot.Fits)
    (events : List (Event E F)) :
    ∃ next, slot.after events = ok next ∧ next.Fits := by
  induction events generalizing slot with
  | nil => exact ⟨slot, rfl, fits⟩
  | cons event events ih =>
    obtain ⟨state, ending, failure⟩ := slot
    cases event with
    | failed raised =>
      cases state
      · simpa [Slot.after, fail_eq] using ih ⟨.Failing, ending, some raised⟩ ⟨fits.1, raised, rfl⟩
      · simpa [Slot.after, fail_eq] using ih ⟨.Failing, ending, some raised⟩ ⟨fits.1, raised, rfl⟩
      · simpa [Slot.after, fail_eq] using ih ⟨.Completed, ending, failure⟩ fits
      · simpa [Slot.after, fail_eq] using ih ⟨.Failed, ending, failure⟩ fits
    | ended came =>
      cases state
      · simpa [Slot.after, complete_eq] using ih ⟨.Completed, some came, failure⟩ ⟨⟨came, rfl⟩, fits.2⟩
      · simpa [Slot.after, complete_eq] using ih ⟨.Failed, ending, failure⟩ fits
      · simpa [Slot.after, complete_eq] using ih ⟨.Completed, ending, failure⟩ fits
      · simpa [Slot.after, complete_eq] using ih ⟨.Failed, ending, failure⟩ fits

/- Informal: `store` only swaps, so what is held and what comes are what is held and what goes back. -/
theorem no_failure_is_lost {E F : Type} (slot : Slot E F) (failure : F) :
    ∃ next back,
      slot.fail failure = ok (next, back) ∧ next.ending = slot.ending ∧
      (next.failure.toList ++ back.toList).Perm (failure :: slot.failure.toList) := by
  obtain ⟨state, ending, held⟩ := slot
  cases state
  · exact ⟨⟨.Failing, ending, some failure⟩, held, by simp [fail_eq], rfl, .refl _⟩
  · exact ⟨⟨.Failing, ending, some failure⟩, held, by simp [fail_eq], rfl, .refl _⟩
  · exact ⟨⟨.Completed, ending, held⟩, some failure, by simp [fail_eq], rfl, List.perm_append_singleton _ _⟩
  · exact ⟨⟨.Failed, ending, held⟩, some failure, by simp [fail_eq], rfl, List.perm_append_singleton _ _⟩

/- Informal: as for a failure. -/
theorem no_end_is_lost {E F : Type} (slot : Slot E F) (ending : E) :
    ∃ next back,
      slot.complete ending = ok (next, back) ∧ next.failure = slot.failure ∧
      (next.ending.toList ++ back.toList).Perm (ending :: slot.ending.toList) := by
  obtain ⟨state, held, failure⟩ := slot
  cases state
  · exact ⟨⟨.Completed, some ending, failure⟩, held, by simp [complete_eq], rfl, .refl _⟩
  · exact ⟨⟨.Failed, held, failure⟩, some ending, by simp [complete_eq], rfl, List.perm_append_singleton _ _⟩
  · exact ⟨⟨.Completed, held, failure⟩, some ending, by simp [complete_eq], rfl, List.perm_append_singleton _ _⟩
  · exact ⟨⟨.Failed, held, failure⟩, some ending, by simp [complete_eq], rfl, List.perm_append_singleton _ _⟩

/- Informal: the last report at which the handler throws is that of the scheduler if it fails, and
else that of the last callback that throws. -/
theorem last_raised {Name : Type} (s : System Name) :
    s.outcomeAfter s.registered.reverse =
      match s.raised.getLast? with
      | none => .completed
      | some source => .handlerPanic source := by
  obtain ⟨panics, schedulerFails, registered, throws⟩ := s
  cases panics <;> cases schedulerFails <;>
    simp [System.outcomeAfter, System.raised, List.getLast?_map]
  cases (System.failing _ registered.reverse).getLast? <;> rfl

/- Informal: `the_last_failure_decides` for the slot of a system that runs, and `last_raised`. -/
theorem driven_refines {E Name : Type} (s : System Name) (ending : E) :
    ∃ last,
      (Slot.new : Slot E (Source Name)).after (s.raised.map .failed ++ [.ended ending]) = ok last ∧
      absOutcome last.outcome = s.driven .pending := by
  obtain ⟨last, steps, _, decides⟩ :=
    the_last_failure_decides (Slot.new : Slot E (Source Name)) ⟨rfl, rfl⟩ rfl s.raised ending
  refine ⟨last, steps, ?_⟩
  rw [decides, System.driven, last_raised]
  simp only [Slot.new, Option.toList_none, List.nil_append]
  cases s.raised.getLast? <;> rfl

/- Informal: a slot with an outcome has ended, so `an_outcome_is_final` leaves it as it is, and
`driven` leaves every outcome but `Pending`. -/
theorem a_second_drive_refines {E Name : Type} (s : System Name) (slot : Slot E (Source Name))
    (ended : actor_system.termination_state.TerminationState.has_ended slot.state = ok true)
    (fits : slot.Fits) (events : List (Event E (Source Name))) :
    ∃ last,
      slot.after events = ok last ∧
      absOutcome last.outcome = s.driven (absOutcome slot.outcome) := by
  refine ⟨slot, an_outcome_is_final slot ended events, ?_⟩
  obtain ⟨flag, same, tells⟩ := has_ended_refines slot fits
  have isSome : slot.outcome ≠ none := tells.mp (by simpa [ended] using same.symm)
  cases found : slot.outcome with
  | none => exact absurd found isSome
  | some outcome => cases outcome <;> rfl

/- Informal: the callbacks run in the reverse order, so the last of them that throws is the first
registered one that throws. The rest is a case split on the two flags. -/
theorem only_a_handler_panic_fails_the_end {E Name : Type} (s : System Name) (ending : E) :
    ∃ last,
      (Slot.new : Slot E (Source Name)).after (s.raised.map .failed ++ [.ended ending]) = ok last ∧
      last.outcome ≠ none ∧ s.OnlyHandlerPanicFails (absOutcome last.outcome) := by
  obtain ⟨last, steps, _, decides⟩ :=
    the_last_failure_decides (Slot.new : Slot E (Source Name)) ⟨rfl, rfl⟩ rfl s.raised ending
  obtain ⟨_, sameSteps, refines⟩ := driven_refines s ending
  obtain rfl : last = _ := by simpa using steps.symm.trans sameSteps
  refine ⟨last, steps, by simp [decides], ?_⟩
  rw [refines]
  obtain ⟨panics, schedulerFails, registered, throws⟩ := s
  cases panics <;> cases schedulerFails <;>
    simp [System.driven, System.outcomeAfter, System.OnlyHandlerPanicFails, System.failing,
      List.filter_reverse]
  cases found : registered.find? throws with
  | none => simpa using found
  | some first => rfl

/- Informal: one callback that throws under a handler that throws. -/
theorem refutes_a_lost_handler_panic :
    ∃ s : System Unit, ¬ s.OnlyHandlerPanicFails .completed :=
  ⟨⟨true, false, [()], fun _ => true⟩, by simp [System.OnlyHandlerPanicFails, System.failing]⟩

/- Informal: two callbacks that throw. The one registered last runs first, and its failure does not
decide. -/
theorem refutes_the_first_handler_panic :
    ∃ s : System Bool, ∃ first,
      (s.failing s.registered.reverse).head? = some first ∧
      ¬ s.OnlyHandlerPanicFails (.handlerPanic (.callback first)) :=
  ⟨⟨true, false, [false, true], fun _ => true⟩, true, by
    simp [System.failing], by simp [System.OnlyHandlerPanicFails, System.failing]⟩

end TerminationOutcome.Proofs
