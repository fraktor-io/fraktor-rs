import StreamDomain.Funs

/-
What the `filter` stage does at each of its events, proved for every answer of the predicate, every demand and
every state of the held element and of the upstream.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `push_drops_emits_or_holds` | `crates/stream/kernel/specs/interface/filter_contract.qnt` | `pushed` (`dropped` / `emitted` / `held`) |
| `only_a_held_element_stops_the_asking` | `crates/stream/kernel/specs/interface/filter_contract.qnt` | `asksUnlessItHolds` |
| `demand_takes_the_held_element` | `crates/stream/kernel/specs/interface/filter_contract.qnt` | `pulled` |
| `completion_waits_only_for_the_held_element` | `crates/stream/kernel/specs/interface/filter_contract.qnt` | `finished`, `completionWaitsOnlyForTheHeldElement` |
| `an_event_keeps_every_passing_element` | `crates/stream/kernel/specs/interface/filter_contract.qnt` | `pushed` / `pulled`, `onlyPassingElementsArrive` |
| `the_receiver_gets_every_passing_element` | `crates/stream/kernel/specs/interface/filter_contract.qnt` | `onlyPassingElementsArrive`, `holdsOnlyWithoutDemand` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev FilterStep := buffering.filter_step.FilterStep

/- Informal: an element that does not pass is dropped and the next one is asked for (`Ops.scala:117`). One that
passes is pushed when the outlet has a demand (lines 111-112), and otherwise stored (lines 113-116). -/
theorem push_drops_emits_or_holds (passes demand : Bool) :
    buffering.filter_step.FilterStep.on_push passes demand = ok
      (if !passes then .Pull else if demand then .EmitAndPull else .Wait) := by
  cases passes <;> cases demand <;> rfl

/- Informal: `onPush` does not call `pull(in)` only in the branch that stores the element (`Ops.scala:110-117`). -/
theorem only_a_held_element_stops_the_asking (passes demand : Bool) :
    buffering.filter_step.FilterStep.on_push passes demand = ok .Wait ↔ (passes = true ∧ demand = false) := by
  cases passes <;> cases demand <;> simp [buffering.filter_step.FilterStep.on_push]

/- Informal: a demand without a stored element does nothing, because the inlet has been pulled
(`Ops.scala:134`). Otherwise the element is pushed, and the stage pulls or, behind a closed inlet, completes
(lines 128-133). -/
theorem demand_takes_the_held_element (holds finished : Bool) :
    buffering.filter_step.FilterStep.on_pull holds finished = ok
      (if !holds then .Wait else if finished then .EmitAndComplete else .EmitAndPull) := by
  cases holds <;> cases finished <;> rfl

/- Informal: `onUpstreamFinish` completes exactly when `buffer.isEmpty` (`Ops.scala:137-139`), and `onPull`
completes exactly when it has emptied the buffer behind a closed inlet (lines 128-133). -/
theorem completion_waits_only_for_the_held_element (holds finished : Bool) :
    (buffering.filter_step.FilterStep.on_upstream_finish holds = ok .Complete ↔ holds = false) ∧
      (buffering.filter_step.FilterStep.on_upstream_finish holds = ok .Wait ↔ holds = true) ∧
      (buffering.filter_step.FilterStep.on_pull holds finished = ok .EmitAndComplete ↔
        (holds = true ∧ finished = true)) := by
  cases holds <;> cases finished <;>
    simp [buffering.filter_step.FilterStep.on_upstream_finish, buffering.filter_step.FilterStep.on_pull]

/-- The stage and its two neighbours: the held element, the demand of the receiver, and what it has got. -/
structure Filtering (T : Type) where
  held : Option T
  demand : Bool
  got : List T

/-- An event of a stage whose upstream is open. An element comes with the answer of the predicate. -/
inductive FilterEvent (T : Type) where
  | element (value : T) (passes : Bool)
  | demand

/-- What the stage does with the step: an emission takes the held element and uses up the demand. -/
def performed {T : Type} (s : Filtering T) (step : FilterStep) : Filtering T :=
  match step with
  | .EmitAndPull | .EmitAndComplete => { held := none, demand := false, got := s.got ++ s.held.toList }
  | _ => s

/-- One event of the stage. The upstream gives an element only while nothing is held, because the stage has not
asked otherwise, so such an element changes nothing. -/
def filterEvent {T : Type} (s : Filtering T) (event : FilterEvent T) : Result (Filtering T) :=
  match event, s.held with
  | .element _ _, some _ => ok s
  | .element value passes, none => do
    let step ← buffering.filter_step.FilterStep.on_push passes s.demand
    ok (performed { s with held := if passes then some value else none } step)
  | .demand, held => do
    let step ← buffering.filter_step.FilterStep.on_pull held.isSome false
    ok (performed { s with demand := true } step)

/-- The passing elements that the upstream could give, in order. `waits` is whether an element is held. -/
def accepted {T : Type} : Bool → Bool → List (FilterEvent T) → List T
  | _, _, [] => []
  | true, demand, .element _ _ :: rest => accepted true demand rest
  | false, demand, .element value true :: rest => value :: accepted (!demand) false rest
  | false, demand, .element _ false :: rest => accepted false demand rest
  | true, _, .demand :: rest => accepted false false rest
  | false, _, .demand :: rest => accepted false true rest

/- Informal: a passing element is pushed or stored (`Ops.scala:110-116`), a demand pushes the stored one
(lines 126-135), and an element is stored only without a demand. -/
theorem an_event_keeps_every_passing_element {T : Type} (s : Filtering T) (event : FilterEvent T)
    (h : s.held.isSome → s.demand = false) :
    ∃ after, filterEvent s event = ok after ∧ (after.held.isSome → after.demand = false) ∧
      ∀ rest, after.got ++ after.held.toList ++ accepted after.held.isSome after.demand rest =
        s.got ++ s.held.toList ++ accepted s.held.isSome s.demand (event :: rest) := by
  obtain ⟨held, demand, got⟩ := s
  cases held with
  | none =>
    cases event with
    | element value passes =>
      cases passes with
      | false =>
        exact ⟨⟨none, demand, got⟩, by simp [filterEvent, push_drops_emits_or_holds, performed], by simp,
          by simp [accepted]⟩
      | true =>
        cases demand with
        | false =>
          exact ⟨⟨some value, false, got⟩, by simp [filterEvent, push_drops_emits_or_holds, performed], by simp,
            by simp [accepted]⟩
        | true =>
          exact ⟨⟨none, false, got ++ [value]⟩, by simp [filterEvent, push_drops_emits_or_holds, performed],
            by simp, by simp [accepted]⟩
    | demand =>
      exact ⟨⟨none, true, got⟩, by simp [filterEvent, demand_takes_the_held_element, performed], by simp,
        by simp [accepted]⟩
  | some value =>
    obtain rfl : demand = false := h rfl
    cases event with
    | element _ _ => exact ⟨⟨some value, false, got⟩, by simp [filterEvent], by simp, by simp [accepted]⟩
    | demand =>
      exact ⟨⟨none, false, got ++ [value]⟩,
        by simp [filterEvent, demand_takes_the_held_element, performed], by simp, by simp [accepted]⟩

/- Informal: by induction over the events. No passing element is lost, repeated or overtaken. -/
theorem the_receiver_gets_every_passing_element {T : Type} (events : List (FilterEvent T)) (s : Filtering T)
    (h : s.held.isSome → s.demand = false) :
    ∃ after, events.foldlM filterEvent s = ok after ∧
      after.got ++ after.held.toList =
        s.got ++ s.held.toList ++ accepted s.held.isSome s.demand events ∧
      (after.held.isSome → after.demand = false) := by
  induction events generalizing s with
  | nil => exact ⟨s, rfl, by simp [accepted], h⟩
  | cons event rest ih =>
    obtain ⟨next, step, hnext, kept⟩ := an_event_keeps_every_passing_element s event h
    obtain ⟨after, run, got, hafter⟩ := ih next hnext
    refine ⟨after, ?_, ?_, hafter⟩
    · rw [List.foldlM_cons, step, bind_tc_ok, run]
    · rw [got, kept rest]

end StreamDomain.Proofs
