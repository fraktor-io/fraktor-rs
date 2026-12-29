-- SPDX-License-Identifier: Apache-2.0
import ConfigMerge.Funs

/-! Value and origin decisions for `fraktor-config-domain::merge` (#1011, #1014, #1024).

The merge rule is a pure decision (`docs/design/config-forward-specs.md:63`).
Apache Pekko v2.0.0 uses config 1.4.9 (`project/Dependencies.scala:63`).
Its `config/src/test/scala/com/typesafe/config/impl/ConfigValueTest.scala:623-647`
specifies the order of origin sources and the default when all objects are empty. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open merge.merge_decision merge.origin_decision merge.value_kind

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

end fraktor_config_domain
