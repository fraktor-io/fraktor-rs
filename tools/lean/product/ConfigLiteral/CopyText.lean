-- SPDX-License-Identifier: Apache-2.0
import ConfigLiteral.Proofs

/-! Proofs for `CopyText` and `TextPlace` (#3593). The theorems state what the text of a copied value means when it is
read back, from the merge rules of HOCON.md:197-205,398-399 and the self-reference rules of HOCON.md:738-761. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain.RenderCopy
open literal.copy_text literal.text_place

/-- A value as the merge rules see it: an object with its fields, or something that merges with nothing. -/
inductive Hocon where
  | plain (id : Nat)
  | object (fields : Nat → Option Nat)

/-- HOCON.md:197-205,398-399: two objects merge and the later one wins. Any other value hides what stands before it. -/
def merge : Hocon → Hocon → Hocon
  | .object above, .object below => .object fun key => (above key).or (below key)
  | above, _ => above

/-- What a key means that stands once for each value, the last one first. -/
def readKey : List Hocon → Option Hocon
  | [] => none
  | value :: below =>
    match readKey below with
    | none => some value
    | some lower => some (merge value lower)

/-- Whether the layers of a merge mean the same at `place` as the one value that they merge to, whatever stands below
    them there. Nothing does at the lowest place, and between the parts of a concatenation there is no key. -/
def KeepsValue (place : TextPlace) : Prop :=
  place ≠ .Operand ∧ ∀ (layers below : List Hocon) (merged : Hocon), (place = .Lowest → below = []) →
    readKey layers = some merged → readKey (layers ++ below) = readKey (merged :: below)

private def one : Hocon := .object fun _ => some 1

private theorem above_loses_value : ¬ KeepsValue .Above := by
  intro h
  have := h.2 [.object (fun _ => none), .plain 0] [one] (.object fun _ => none) (by simp) rfl
  simp [readKey, merge, one] at this
  exact absurd (congrFun this 0) (by simp)

private theorem lowest_keeps_value : KeepsValue .Lowest := by
  refine ⟨by simp, fun layers below merged hbelow hmerged => ?_⟩
  simp [hbelow rfl, hmerged, readKey]

/-- A merge that was copied from another field has its key once for each layer exactly where that keeps its value.
    Everywhere else a reference to the field stands for it. -/
theorem merge_is_spelled_out_iff_it_keeps_its_value (place : TextPlace) :
    ∃ text, CopyText.decide place true false false = ok text ∧ (text = .Value ↔ KeepsValue place) := by
  cases place with
  | Lowest => exact ⟨.Value, by simp [CopyText.decide], by simp [lowest_keeps_value]⟩
  | Above => exact ⟨.Reference, by simp [CopyText.decide], by simp [above_loses_value]⟩
  | Operand => exact ⟨.Reference, by simp [CopyText.decide], by simp [KeepsValue]⟩

/-- A reference in the field that the copy belongs to reads what stands below it there (HOCON.md:738-746), and that can
    be another value. So the layers are written there, unless there is no key for them. -/
theorem merge_in_its_own_field_is_no_reference_above (refersBack : Bool) :
    (∃ text, CopyText.decide .Above true true refersBack = ok text ∧ text ≠ .Reference) ∧
      ∃ (layers below : List Hocon) (merged : Hocon), readKey layers = some merged ∧
        readKey below ≠ readKey (merged :: below) :=
  ⟨⟨.Value, by simp [CopyText.decide], by simp⟩, [.plain 0], [.plain 1], .plain 0, rfl, by simp [readKey, merge]⟩

/-- What a reader has at `here` of a value from the field `owner`, given what its text means in a field. -/
def readText {Field Value : Type} (written : Field → Value) (owner here : Field) : CopyText → Value
  | .Value => written here
  | .Reference => written owner

/-- At every place the text means what the value means in the field that it was copied from. The assumptions are what
    the flags mean: a text without a reference back to that field means the same in both. A reference inside the field
    stands for a copy of its lower layers, and those are what it reads there (HOCON.md:738-746). -/
theorem copy_text_means_what_its_field_does {Field Value : Type} (written : Field → Value) (owner here : Field)
    (place : TextPlace) (isMerge isOwnField refersBack : Bool)
    (own : isOwnField = true → here = owner) (free : refersBack = false → written here = written owner) :
    ∃ text, CopyText.decide place isMerge isOwnField refersBack = ok text ∧
      readText written owner here text = written owner := by
  have hown : isOwnField = true → written here = written owner := fun h => by rw [own h]
  cases place <;> cases isMerge <;> cases isOwnField <;> cases refersBack <;>
    simp_all [CopyText.decide, readText]

/-- A value that is no merge is written as it is at every place where its text means the same: in its own field, and
    without a reference back everywhere. -/
theorem plain_copy_is_a_reference_iff_it_refers_back (place : TextPlace) (isOwnField refersBack : Bool) :
    ∃ text, CopyText.decide place false isOwnField refersBack = ok text ∧
      (text = .Reference ↔ refersBack = true ∧ isOwnField = false) := by
  cases place <;> cases isOwnField <;> cases refersBack <;> simp [CopyText.decide]

/-- One step on the way from the root of a text to a value. -/
inductive Step where
  | entry
  | layer (isLast : Bool)
  | element
  | operand

/-- Whether nothing can stand below a value, the innermost step first. An entry of an object merges with the entry of
    the object below (HOCON.md:197-205), and an element of a list merges with nothing. -/
def NothingBelow : List Step → Prop
  | [] => True
  | .entry :: way => NothingBelow way
  | .layer isLast :: way => isLast = true ∧ NothingBelow way
  | .element :: _ => True
  | .operand :: _ => False

/-- The place that the renderer has for a value at the end of the way. -/
def placeAlong : List Step → Result TextPlace
  | [] => ok .Lowest
  | .entry :: way => do
    let around ← placeAlong way
    TextPlace.entry around
  | .layer isLast :: way => do
    let around ← placeAlong way
    TextPlace.layer around isLast
  | .element :: _ => ok .Lowest
  | .operand :: _ => ok .Operand

/-- The place is the lowest one exactly where nothing can stand below the value. -/
theorem place_is_lowest_iff_nothing_below (way : List Step) :
    ∃ place, placeAlong way = ok place ∧ (place = .Lowest ↔ NothingBelow way) := by
  induction way with
  | nil => exact ⟨_, rfl, by simp [NothingBelow]⟩
  | cons step way ih =>
    obtain ⟨place, hplace, hiff⟩ := ih
    cases step with
    | entry =>
      simp only [placeAlong, hplace, NothingBelow, ← hiff]
      cases place <;> simp [TextPlace.entry]
    | layer isLast =>
      simp only [placeAlong, hplace, NothingBelow, ← hiff]
      cases place <;> cases isLast <;> simp [TextPlace.layer]
    | element => exact ⟨_, rfl, by simp [NothingBelow]⟩
    | operand => exact ⟨_, rfl, by simp [NothingBelow]⟩

end fraktor_config_domain.RenderCopy
