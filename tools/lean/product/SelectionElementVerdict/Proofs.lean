import RestartHistory.Funs

/-! Proofs about `SelectionElementVerdict`
(`crates/actor/kernel-domain/src/actor/selection_element_verdict.rs`, #3040) against the Spec
translated from `crates/actor/kernel/specs/interface/malformed_selection_contract.qnt`:

| `malformed_selection_contract.qnt` | theorem |
|---|---|
| `resolved`, the lookup of the head | `for_lookup_refines` |
| `unresolved`, one element | `for_received_path_refines` |
| `unresolved`, every head and rest | `received_path_matches_unresolved` |
| `noEmptyReferenceForAMalformedElement` | `received_path_accepts_iff_well_formed` |
| `ActorPath./` reads the uid first | `the_uid_is_reported_before_the_separator` |
| `mutantMalformedIsDeadLetter` | `refutes_mutant_malformed_is_a_name` |

`for_told_path` has no place in that contract, which is about received selections. Its theorems
state how it differs: it misses the bad uid and nothing else.
-/

namespace SelectionElementVerdict.Spec

/-- How reading one element ends. -/
inductive Reading | name | failedOnUid | failedOnSeparator
  deriving DecidableEq, Repr

/-- The kinds of element of the contract (`Head` and `Rest`); a `legal` one is a name of anybody. -/
inductive Element | legal | badUid | separator
  deriving DecidableEq, Repr

/-- `getSingleChild` reads the uid and compares the name (`Children.scala:230-243`). -/
def lookup (uidIsNumber : Bool) : Reading :=
  if uidIsNumber then .name else .failedOnUid

/-- `ActorPath./` splits the uid off (`ActorPath.scala:367-370`, `ActorCell.scala:399-403`), and
only then does the new `ChildActorPath` check its name (`ActorPath.scala:359-360`). -/
def pathStep (uidIsNumber hasSeparator : Bool) : Reading :=
  match lookup uidIsNumber with
  | .name => if hasSeparator then .failedOnSeparator else .name
  | failure => failure

/-- What `resolved` and `unresolved` of the contract say about a selection whose empty reference
is made: the first element that is no name decides (`ActorPath.scala:231-232`). -/
def unresolved : Element → Option Element → Reading
  | .badUid, _ => .failedOnUid
  | .separator, _ => .failedOnSeparator
  | .legal, some .badUid => .failedOnUid
  | .legal, some .separator => .failedOnSeparator
  | .legal, some .legal => .name
  | .legal, none => .name

/-- Whether the text after `#`, if any, is a number. -/
def Element.uidIsNumber : Element → Bool
  | .badUid => false
  | _ => true

/-- Whether the name holds a `/`. -/
def Element.hasSeparator : Element → Bool
  | .separator => true
  | _ => false

end SelectionElementVerdict.Spec

namespace SelectionElementVerdict.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain SelectionElementVerdict.Spec

abbrev RustVerdict := actor.selection_element_verdict.SelectionElementVerdict

/-- Abstraction map from the extracted verdict to `Spec.Reading`. -/
def absVerdict : RustVerdict → Reading
  | .Name => .name
  | .InvalidUid => .failedOnUid
  | .PathSeparator => .failedOnSeparator

/- Informal: both sides look at one Boolean; its two values close the proof. -/
theorem for_lookup_refines (uidIsNumber : Bool) :
    ∃ v,
      actor.selection_element_verdict.SelectionElementVerdict.for_lookup uidIsNumber = ok v ∧
      absVerdict v = lookup uidIsNumber := by
  cases uidIsNumber <;>
    simp [actor.selection_element_verdict.SelectionElementVerdict.for_lookup, lookup, absVerdict]

/- Informal: the four combinations of the two checks give what `ActorPath./` gives. -/
theorem for_received_path_refines (uidIsNumber hasSeparator : Bool) :
    ∃ v,
      actor.selection_element_verdict.SelectionElementVerdict.for_received_path
        uidIsNumber hasSeparator = ok v ∧
      absVerdict v = pathStep uidIsNumber hasSeparator := by
  cases uidIsNumber <;> cases hasSeparator <;>
    simp [actor.selection_element_verdict.SelectionElementVerdict.for_received_path, pathStep,
      lookup, absVerdict]

/-- The verdict on one element of the contract. -/
def readElement (e : Element) : Result RustVerdict :=
  actor.selection_element_verdict.SelectionElementVerdict.for_received_path
    e.uidIsNumber e.hasSeparator

/-- The elements from the first to the last, up to the first that is no name. -/
def readPath (head : Element) (rest : Option Element) : Result RustVerdict := do
  let first ← readElement head
  match first with
  | .Name =>
    match rest with
    | some e => readElement e
    | none => ok .Name
  | failure => ok failure

/- Informal: reading the elements one after another with the extracted function ends as the
contract says, for every head and every rest. -/
theorem received_path_matches_unresolved (head : Element) (rest : Option Element) :
    ∃ v, readPath head rest = ok v ∧ absVerdict v = unresolved head rest := by
  cases head <;> rcases rest with _ | (_ | _ | _) <;>
    simp [readPath, readElement, Element.uidIsNumber, Element.hasSeparator, unresolved, absVerdict,
      actor.selection_element_verdict.SelectionElementVerdict.for_received_path]

/- Informal: an empty reference is made only from elements that pass both checks. -/
theorem received_path_accepts_iff_well_formed (uidIsNumber hasSeparator : Bool) :
    actor.selection_element_verdict.SelectionElementVerdict.for_received_path
        uidIsNumber hasSeparator = ok .Name ↔
      uidIsNumber = true ∧ hasSeparator = false := by
  cases uidIsNumber <;> cases hasSeparator <;>
    simp [actor.selection_element_verdict.SelectionElementVerdict.for_received_path]

/- Informal: an element with both defects fails on its uid, whatever its name holds. -/
theorem the_uid_is_reported_before_the_separator (hasSeparator : Bool) :
    actor.selection_element_verdict.SelectionElementVerdict.for_received_path
        false hasSeparator = ok .InvalidUid := by
  cases hasSeparator <;>
    simp [actor.selection_element_verdict.SelectionElementVerdict.for_received_path]

/- Informal: a told path agrees with the original exactly when the uid is a number or absent. -/
theorem told_path_differs_only_on_a_bad_uid (uidIsNumber hasSeparator : Bool) :
    (∃ v,
      actor.selection_element_verdict.SelectionElementVerdict.for_told_path hasSeparator = ok v ∧
      absVerdict v = pathStep uidIsNumber hasSeparator) ↔ uidIsNumber = true := by
  cases uidIsNumber <;> cases hasSeparator <;>
    simp [actor.selection_element_verdict.SelectionElementVerdict.for_told_path, pathStep, lookup,
      absVerdict]

/- Informal: a told path never fails on a uid. -/
theorem told_path_never_fails_on_a_uid (hasSeparator : Bool) :
    actor.selection_element_verdict.SelectionElementVerdict.for_told_path hasSeparator ≠
      ok .InvalidUid := by
  cases hasSeparator <;>
    simp [actor.selection_element_verdict.SelectionElementVerdict.for_told_path]

/- Informal: refutes the rule that takes every element for a name, which makes a dead letter of a
malformed one (`mutantMalformedIsDeadLetter`). -/
theorem refutes_mutant_malformed_is_a_name :
    ¬ (∀ uidIsNumber hasSeparator : Bool,
      absVerdict .Name = pathStep uidIsNumber hasSeparator) := by
  intro h
  have hFalse := h false false
  simp [absVerdict, pathStep, lookup] at hFalse

/- Informal: refutes the rule that checks the separator before the uid. -/
theorem refutes_mutant_separator_first :
    ¬ (∀ uidIsNumber hasSeparator : Bool,
      (if hasSeparator then Reading.failedOnSeparator else lookup uidIsNumber) =
        pathStep uidIsNumber hasSeparator) := by
  intro h
  have hFalse := h false true
  simp [pathStep, lookup] at hFalse

end SelectionElementVerdict.Proofs
