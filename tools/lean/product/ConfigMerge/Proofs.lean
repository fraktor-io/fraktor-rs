-- SPDX-License-Identifier: Apache-2.0
import ConfigMerge.Funs

/-! Value and origin decisions for `fraktor-config-domain::merge` (#1011, #1014, #1024, #3631).

The merge rule is a pure decision (`docs/design/config-forward-specs.md:63`).
Apache Pekko v2.0.0 uses config 1.4.9 (`project/Dependencies.scala:63`).
Its `config/src/test/scala/com/typesafe/config/impl/ConfigValueTest.scala:623-647`
specifies the order of origin sources and the default when all objects are empty. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open merge.fallback_rule merge.merge_decision merge.operand_join merge.origin_decision merge.value_kind

/-- Origin selection succeeds for every pair of objects, including two empty objects. -/
theorem origin_decide_total (winnerEmpty fallbackEmpty : Bool) :
    ∃ decision, OriginDecision.decide winnerEmpty fallbackEmpty = ok decision := by
  cases winnerEmpty <;> cases fallbackEmpty <;> exact ⟨_, rfl⟩

/-- Keep the sources of nonempty objects in input order. If none remain, keep the first source. -/
theorem origin_sources {α : Type} (winner fallback : α) (winnerEmpty fallbackEmpty : Bool) :
    (do let decision ← OriginDecision.decide winnerEmpty fallbackEmpty
        ok (match decision with
          | .Winner => [winner]
          | .Fallback => [fallback]
          | .Both => [winner, fallback])) =
    (let inputs := [(winner, winnerEmpty), (fallback, fallbackEmpty)]
     let sources := (inputs.filter (fun p => !p.2)).map Prod.fst
     ok (if sources.isEmpty then [winner] else sources)) := by
  cases winnerEmpty <;> cases fallbackEmpty <;> simp [OriginDecision.decide]

/-- The `with_fallback` decision table is total over all pairs of value kinds. -/
theorem decide_total (winner fallback : ValueKind) :
    ∃ decision, MergeDecision.decide winner fallback = ok decision := by
  cases winner <;> cases fallback <;> exact ⟨_, rfl⟩

/-- Two values merge as objects exactly when the receiver is an open object and the fallback is an
    object (open or closed). -/
theorem object_object_merges (winner fallback : ValueKind) :
    MergeDecision.decide winner fallback = ok .MergeObjects ↔
      winner = .Object ∧ (fallback = .Object ∨ fallback = .ClosedObject) := by
  cases winner <;> cases fallback <;> simp [MergeDecision.decide]

/-- A resolved non-object receiver (scalar or list) always hides its fallback. -/
theorem non_object_hides_fallback (winner fallback : ValueKind) :
    (winner = .Scalar ∨ winner = .List) →
      MergeDecision.decide winner fallback = ok .KeepWinner := by
  cases winner <;> cases fallback <;> simp [MergeDecision.decide]

/-- An unresolved receiver with any present fallback delays the merge, and an open object over
    an unresolved fallback also delays the merge. -/
theorem unresolved_winner_delays (fallback : ValueKind) :
    (fallback ≠ .Absent → MergeDecision.decide .Unresolved fallback = ok .DelayMerge) ∧
    MergeDecision.decide .Object .Unresolved = ok .DelayMerge := by
  cases fallback <;> simp [MergeDecision.decide]

/-- An absent receiver takes any present fallback and stays absent when the fallback is also
    absent. -/
theorem absent_takes_fallback (fallback : ValueKind) :
    (fallback ≠ .Absent → MergeDecision.decide .Absent fallback = ok .TakeFallback) ∧
    MergeDecision.decide .Absent .Absent = ok .KeepAbsent := by
  cases fallback <;> simp [MergeDecision.decide]

/-- Chaining three fallbacks yields the same resulting value kind regardless of grouping. -/
theorem fallback_assoc_on_kinds (a b c : ValueKind) :
    (do let d1 ← MergeDecision.decide a b
        let ab ← MergeDecision.result_kind d1 a b
        let d2 ← MergeDecision.decide ab c
        MergeDecision.result_kind d2 ab c) =
    (do let d1 ← MergeDecision.decide b c
        let bc ← MergeDecision.result_kind d1 b c
        let d2 ← MergeDecision.decide a bc
        MergeDecision.result_kind d2 a bc) := by
  cases a <;> cases b <;> cases c <;> simp [MergeDecision.decide, MergeDecision.result_kind]

/-- A resolved non-object receiver is idempotent under any fallback. -/
theorem resolved_non_object_idempotent (winner fallback : ValueKind) :
    (winner = .Scalar ∨ winner = .List) →
      (do let decision ← MergeDecision.decide winner fallback
          MergeDecision.result_kind decision winner fallback) = ok winner := by
  cases winner <;> cases fallback <;> simp [MergeDecision.decide, MergeDecision.result_kind]

/-- Lists never merge with any value, whether as receiver or as fallback. -/
theorem list_never_merges (winner fallback : ValueKind) :
    (winner = .List ∨ fallback = .List) →
      MergeDecision.decide winner fallback ≠ ok .MergeObjects := by
  cases winner <;> cases fallback <;> simp [MergeDecision.decide]

/-- What happens to an object on the way from its definition to a copy of it. -/
inductive ObjectStep
  /-- A lookup finds it, and a field around it has replaced a value. -/
  | hidden
  /-- That lookup ends. -/
  | lookupEnds
  /-- It is merged with an object below it, which has replaced a value or not. -/
  | merged (hasReplaced : Bool)

/-- The rule of an object after `steps`, the last of them first. -/
def ruleAfter (hasReplaced : Bool) : List ObjectStep → Result FallbackRule
  | [] => FallbackRule.of_definition hasReplaced
  | .hidden :: earlier => do let rule ← ruleAfter hasReplaced earlier; rule.hide_from_lookup
  | .lookupEnds :: earlier => do let rule ← ruleAfter hasReplaced earlier; rule.end_lookup
  | .merged below :: earlier => do
    let rule ← ruleAfter hasReplaced earlier
    let below ← FallbackRule.of_definition below
    rule.merge below

/-- Whether the object, or one that it was merged with, stands above a value of another kind (HOCON.md:207-212). -/
def replacedValue (hasReplaced : Bool) : List ObjectStep → Bool
  | [] => hasReplaced
  | .merged below :: earlier => below || replacedValue hasReplaced earlier
  | _ :: earlier => replacedValue hasReplaced earlier

/-- Whether a lookup that has not ended yet may read nothing more. -/
def hiddenNow : List ObjectStep → Bool
  | [] => false
  | .hidden :: _ => true
  | .lookupEnds :: _ => false
  | .merged _ :: earlier => hiddenNow earlier

private theorem rule_after (hasReplaced : Bool) (steps : List ObjectStep) :
    ruleAfter hasReplaced steps = ok (if replacedValue hasReplaced steps then .Ignore
      else if hiddenNow steps then .HiddenFromLookup else .Merge) := by
  induction steps with
  | nil => cases hasReplaced <;> simp [ruleAfter, replacedValue, hiddenNow, FallbackRule.of_definition]
  | cons step earlier ih =>
    rcases step with _ | _ | below
    · cases hr : replacedValue hasReplaced earlier <;> cases hh : hiddenNow earlier <;>
        simp [ruleAfter, ih, replacedValue, hiddenNow, hr, hh, FallbackRule.hide_from_lookup]
    · cases hr : replacedValue hasReplaced earlier <;> cases hh : hiddenNow earlier <;>
        simp [ruleAfter, ih, replacedValue, hiddenNow, hr, hh, FallbackRule.end_lookup]
    · cases below <;> cases hr : replacedValue hasReplaced earlier <;> cases hh : hiddenNow earlier <;>
        simp [ruleAfter, ih, replacedValue, hiddenNow, hr, hh, FallbackRule.of_definition, FallbackRule.merge]

/-- An object merges with the values below it unless it has replaced a value, or the lookup that has found it may read
    nothing more (HOCON.md:207-212,228-238). This holds after every sequence of lookups and merges. -/
theorem object_is_closed_iff_replaced_or_hidden (hasReplaced : Bool) (steps : List ObjectStep) :
    ∃ rule kind, ruleAfter hasReplaced steps = ok rule ∧ rule.value_kind = ok kind ∧
      (kind = .ClosedObject ↔ replacedValue hasReplaced steps = true ∨ hiddenNow steps = true) ∧
      (kind = .Object ↔ replacedValue hasReplaced steps = false ∧ hiddenNow steps = false) := by
  rw [rule_after]
  cases replacedValue hasReplaced steps <;> cases hiddenNow steps <;> simp [FallbackRule.value_kind]

/-- A copy is what a lookup hands on at its end. It merges with nothing below exactly when its object has replaced a
    value, whatever the lookup has met around the object (`replacedValueEndsTheMerge`, `copiesMerge` and
    `entriesMergeForThemselves` in `config_covered_object_contract.qnt`). -/
theorem copy_is_closed_iff_its_object_has_replaced_a_value (hasReplaced : Bool) (steps : List ObjectStep) :
    ∃ rule kind, ruleAfter hasReplaced (.lookupEnds :: steps) = ok rule ∧ rule.value_kind = ok kind ∧
      (kind = .ClosedObject ↔ replacedValue hasReplaced steps = true) := by
  obtain ⟨rule, kind, hrule, hkind, hclosed, _⟩ := object_is_closed_iff_replaced_or_hidden hasReplaced (.lookupEnds :: steps)
  exact ⟨rule, kind, hrule, hkind, by simpa [replacedValue, hiddenNow] using hclosed⟩

/-- An operand of a concatenation: whether it is an object, whether something in it has replaced a value, and whether a
    reference in it leads back to the field. -/
structure Operand where
  isObject : Bool
  hasReplaced : Bool
  leadsBack : Bool

/-- For any operands, a concatenation is kept only when no text can lose a replaced value by it, or when joining is not
    possible: an operand is no object yet, or one has to stay the reference that leads back to the field
    (HOCON.md:207-212,228-238,669-678). -/
theorem kept_operands_lose_no_replaced_value (operands : List Operand) :
    ∃ join, OperandJoin.decide (operands.all (·.isObject)) (operands.any (·.hasReplaced))
        (operands.any (·.leadsBack)) = ok join ∧
      (join = .Later ↔ (∀ operand ∈ operands, operand.hasReplaced = false) ∨
        (∃ operand ∈ operands, operand.isObject = false) ∨ (∃ operand ∈ operands, operand.leadsBack = true)) := by
  have hobjects : operands.all (·.isObject) = false ↔ ∃ operand ∈ operands, operand.isObject = false := by simp
  have hreplaced : operands.any (·.hasReplaced) = false ↔ ∀ operand ∈ operands, operand.hasReplaced = false := by simp
  have hback : operands.any (·.leadsBack) = true ↔ ∃ operand ∈ operands, operand.leadsBack = true := by simp
  rw [← hobjects, ← hreplaced, ← hback]
  cases operands.all (·.isObject) <;> cases operands.any (·.hasReplaced) <;> cases operands.any (·.leadsBack) <;>
    simp [OperandJoin.decide]

end fraktor_config_domain
