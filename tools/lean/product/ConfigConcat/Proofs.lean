-- SPDX-License-Identifier: Apache-2.0
import ConfigConcat.Funs

/-! Formal proofs for `fraktor-config-domain::concat` (`ConcatKind`, `ConcatDecision`, #1009). -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open concat.concat_decision concat.concat_kind

/-- Two values join into a string exactly when both are simple values. -/
theorem concat_strings_is_string (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .JoinStrings ↔ left = .Simple ∧ right = .Simple := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- Two values append into a list exactly when both are lists. -/
theorem concat_lists_is_list (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .AppendLists ↔ left = .List ∧ right = .List := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- Two values merge into an object exactly when both are objects. -/
theorem concat_objects_merges (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .MergeObjects ↔ left = .Object ∧ right = .Object := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- A concatenation is rejected exactly when the kinds differ. -/
theorem concat_mixed_rejected (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .Reject ↔ left ≠ right := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- The whitespace between two values survives exactly when both are simple values. -/
theorem whitespace_kept_between_strings_only (left right : ConcatKind) :
    (do let decision ← ConcatDecision.decide left right
        ConcatDecision.keeps_whitespace decision) = ok true ↔ left = .Simple ∧ right = .Simple := by
  cases left <;> cases right <;> simp [ConcatDecision.decide, ConcatDecision.keeps_whitespace]

end fraktor_config_domain
