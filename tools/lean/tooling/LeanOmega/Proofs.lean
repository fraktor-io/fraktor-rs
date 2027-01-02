-- SPDX-License-Identifier: Apache-2.0
import LeanOmega.Funs
import LeanOmega.Spec

/-! The decision of `tools/xtask/check-domain/src/lean_omega.rs` meets `LeanOmega.Spec` (#2164), for
every count and every limit that a `usize` holds, and with or without an entry in the baseline. -/

namespace LeanOmega.Proofs
open Aeneas Aeneas.Std Result check_domain.lean_omega LeanOmega.Spec

/-- A file passes exactly when it has no more occurrences than the baseline allows. -/
theorem within_iff (count : Usize) (limit : Option Usize) :
    limit_verdict count limit = ok .Within ↔ count.val ≤ allowance limit := by
  unfold limit_verdict
  cases limit with
  | none => by_cases h : 0 < count.val <;> simp [allowance, h] <;> scalar_tac
  | some allowed =>
    by_cases h : allowed.val < count.val <;> simp [allowance, h]
    scalar_tac

/-- A file is rejected exactly when it has more, and the verdict names the allowance. -/
theorem exceeded_iff (count : Usize) (limit : Option Usize) (allowed : Usize) :
    limit_verdict count limit = ok (.Exceeded allowed) ↔
      allowance limit < count.val ∧ allowed.val = allowance limit := by
  unfold limit_verdict
  cases limit with
  | none =>
    by_cases h : 0 < count.val <;> simp [allowance, h]
    scalar_tac
  | some limit =>
    by_cases h : limit.val < count.val <;> simp [allowance, h]
    scalar_tac

/-- Every file gets a verdict. No count and no limit makes the decision fail. -/
theorem verdict_total (count : Usize) (limit : Option Usize) :
    ∃ verdict, limit_verdict count limit = ok verdict := by
  by_cases h : count.val ≤ allowance limit
  · exact ⟨_, (within_iff count limit).mpr h⟩
  · cases limit with
    | none => exact ⟨.Exceeded 0#usize, (exceeded_iff _ _ _).mpr ⟨by scalar_tac, by simp [allowance]⟩⟩
    | some allowed => exact ⟨.Exceeded allowed, (exceeded_iff _ _ _).mpr ⟨by scalar_tac, rfl⟩⟩

/-- The faults are exactly the new occurrences: none is missed, and no allowed one is reported. -/
theorem fault_iff_new (count : Usize) (limit : Option Usize) (verdict : LimitVerdict)
    (judged : limit_verdict count limit = ok verdict) (position : Nat) :
    position ∈ faults (List.range count.val) verdict ↔ IsNew count.val limit position := by
  cases verdict with
  | Within =>
    have bounded := (within_iff count limit).mp judged
    simp only [faults, List.not_mem_nil, IsNew, false_iff, not_and, Nat.not_le]
    exact fun inside => Nat.lt_of_lt_of_le inside bounded
  | Exceeded allowed =>
    obtain ⟨_, same⟩ := (exceeded_iff count limit allowed).mp judged
    simp only [faults, IsNew, same, List.mem_drop_iff_getElem, List.length_range, List.getElem_range]
    constructor
    · rintro ⟨offset, inside, rfl⟩
      exact ⟨by scalar_tac, by scalar_tac⟩
    · rintro ⟨inside, new⟩
      exact ⟨position - allowance limit, by scalar_tac, by scalar_tac⟩

/-- The report of a file has one fault for each occurrence above the allowance. -/
theorem fault_count {α : Type} (occurrences : List α) (count : Usize) (limit : Option Usize)
    (verdict : LimitVerdict) (counted : occurrences.length = count.val)
    (judged : limit_verdict count limit = ok verdict) :
    (faults occurrences verdict).length = count.val - allowance limit := by
  cases verdict with
  | Within =>
    have bounded := (within_iff count limit).mp judged
    simp [faults, Nat.sub_eq_zero_of_le bounded]
  | Exceeded allowed =>
    obtain ⟨_, same⟩ := (exceeded_iff count limit allowed).mp judged
    simp [faults, counted, same]

/-- A file without an entry passes only without an occurrence. -/
theorem unlisted_file_passes_iff (count : Usize) :
    limit_verdict count none = ok .Within ↔ count.val = 0 := by
  simp [within_iff, allowance]

/-- One occurrence more than the limit is enough to fail, up to the largest `usize`. -/
theorem first_new_occurrence_fails (count allowed : Usize) (next : count.val = allowed.val + 1) :
    limit_verdict count (some allowed) = ok (.Exceeded allowed) :=
  (exceeded_iff _ _ _).mpr ⟨by simp only [allowance]; scalar_tac, rfl⟩

end LeanOmega.Proofs
