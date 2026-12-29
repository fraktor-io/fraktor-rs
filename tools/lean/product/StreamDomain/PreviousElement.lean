import StreamDomain.Funs

/-
Which element `dropRepeated` compares the next one with, proved for every type of element, every predicate and
every sequence of elements, failures of the predicate and directives.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `starts_without_a_previous_element` | `crates/stream/kernel/specs/interface/drop_repeated_contract.qnt` | `initialOf` |
| `get_returns_the_previous_element` | `crates/stream/kernel/specs/interface/drop_repeated_contract.qnt` | `compared` (`match s.previous`) |
| `compared_element_becomes_the_previous_one` | `crates/stream/kernel/specs/interface/drop_repeated_contract.qnt` | `dropped` / `emitted`, `previousIsTheLastCompared` |
| `emitted_iff_first_or_distinct` | `crates/stream/kernel/specs/interface/drop_repeated_contract.qnt` | `compared`, `onlyDistinctElementsPass` |
| `only_restart_forgets` | `crates/stream/kernel/specs/interface/drop_repeated_contract.qnt` | `failed`, `previousIsTheLastCompared` |
| `previous_element_follows_the_last_compared` | `crates/stream/kernel/specs/interface/drop_repeated_contract.qnt` | `previousAfter`, `previousIsTheLastCompared` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev PreviousElement := supervision.previous_element.PreviousElement

/- Informal: `last` starts as `OptionVal.none` (`DropRepeated.scala:41`). -/
theorem starts_without_a_previous_element (T : Type) :
    supervision.previous_element.PreviousElement.new T = ok { element := none } := rfl

/- Informal: the predicate gets the element that was stored (`DropRepeated.scala:44-47`). -/
theorem get_returns_the_previous_element {T : Type} (p : PreviousElement T) :
    supervision.previous_element.PreviousElement.get p = ok p.element := by
  unfold supervision.previous_element.PreviousElement.get
  cases h : p.element <;> simp

/- Informal: `last = OptionVal.Some(elem)` stands behind both branches of the comparison
(`DropRepeated.scala:47-52`), and the first element is stored as well (line 66). The answer of the predicate,
and so whether the element is emitted, does not matter. -/
theorem compared_element_becomes_the_previous_one {T : Type} (p : PreviousElement T) (element : T)
    (repeated : Bool) :
    ∃ emitted, supervision.previous_element.PreviousElement.replace p element repeated =
      ok (emitted, { element := some element }) := by
  unfold supervision.previous_element.PreviousElement.replace
  cases h : p.element <;> simp

/- Informal: an element is pushed when nothing is before it (`DropRepeated.scala:65-67`) or when the predicate
is false (lines 47-51), and in no other case. -/
theorem emitted_iff_first_or_distinct {T : Type} (p after : PreviousElement T) (element : T)
    (repeated emitted : Bool)
    (h : supervision.previous_element.PreviousElement.replace p element repeated = ok (emitted, after)) :
    emitted = true ↔ (p.element = none ∨ repeated = false) := by
  unfold supervision.previous_element.PreviousElement.replace at h
  cases hp : p.element <;> cases repeated <;> simp [hp] at h <;> simp [← h.1]

/-- What the stage does to the operator when the predicate failed: it calls `forget` for the outcome that resets. -/
def afterFailure {T : Type} (p : PreviousElement T)
    (directive : supervision.supervision_directive.SupervisionDirective) : Result (PreviousElement T) := do
  let outcome ← supervision.supervision_outcome.SupervisionOutcome.resolve directive
  match outcome with
  | .ResetAndPull => supervision.previous_element.PreviousElement.forget p
  | _ => ok p

/- Informal: `Restart` sets `last` to `OptionVal.none`, `Resume` and `Stop` leave it as it is
(`DropRepeated.scala:55-63`). -/
theorem only_restart_forgets {T : Type} (p : PreviousElement T)
    (directive : supervision.supervision_directive.SupervisionDirective) :
    afterFailure p directive = ok (match directive with
      | .Restart => { element := none }
      | _ => p) := by
  unfold afterFailure supervision.supervision_outcome.SupervisionOutcome.resolve
    supervision.previous_element.PreviousElement.forget
  cases directive <;> simp

/-- One push of `dropRepeated`. `predicate previous element` is `none` when the predicate fails. -/
def pushed {T : Type} (predicate : T → T → Option Bool)
    (directive : supervision.supervision_directive.SupervisionDirective) (p : PreviousElement T) (element : T) :
    Result (PreviousElement T) := do
  let previous ← supervision.previous_element.PreviousElement.get p
  match previous with
  | none =>
    let (_, after) ← supervision.previous_element.PreviousElement.replace p element false
    ok after
  | some previous =>
    match predicate previous element with
    | none => afterFailure p directive
    | some repeated =>
      let (_, after) ← supervision.previous_element.PreviousElement.replace p element repeated
      ok after

/-- `previousAfter` of the spec, for any predicate: the last element that did not fail, and nothing behind a
restart. -/
def previousAfter {T : Type} (predicate : T → T → Option Bool)
    (directive : supervision.supervision_directive.SupervisionDirective) (start : Option T)
    (elements : List T) : Option T :=
  elements.foldl (fun previous element =>
    if previous.any (fun previous => (predicate previous element).isNone) then
      match directive with
      | .Restart => none
      | _ => previous
    else some element) start

/- Informal: by induction over the elements. Each push stores the element that it compared, a failure keeps or
forgets the stored one (`DropRepeated.scala:42-70`), and no push fails. -/
theorem previous_element_follows_the_last_compared {T : Type} (predicate : T → T → Option Bool)
    (directive : supervision.supervision_directive.SupervisionDirective) (elements : List T)
    (p : PreviousElement T) :
    elements.foldlM (pushed predicate directive) p =
      ok { element := previousAfter predicate directive p.element elements } := by
  induction elements generalizing p with
  | nil => rfl
  | cons element rest ih =>
    have step : pushed predicate directive p element =
        ok { element := previousAfter predicate directive p.element [element] } := by
      unfold pushed previousAfter
      rw [get_returns_the_previous_element]
      obtain ⟨before⟩ := p
      cases before with
      | none =>
        obtain ⟨_, h⟩ := compared_element_becomes_the_previous_one { element := none } element false
        simp [h]
      | some previous =>
        cases hr : predicate previous element with
        | none => cases directive <;> simp [hr, only_restart_forgets]
        | some repeated =>
          obtain ⟨_, h⟩ :=
            compared_element_becomes_the_previous_one { element := some previous } element repeated
          simp [h, hr]
    rw [List.foldlM_cons, step, bind_tc_ok, ih]
    simp [previousAfter]

end StreamDomain.Proofs
