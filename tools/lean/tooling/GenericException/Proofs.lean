-- SPDX-License-Identifier: Apache-2.0
import GenericException.Funs
import GenericException.Spec

/-! Source: tools/syn-check/notes/generic-exception-usage.md, "The lock" (#3040).
    The verdicts are stateless pure decisions with no state transitions, ordering, or
    concurrency (Quint/MBT do not apply). -/

namespace GenericException

open Aeneas Aeneas.Std Result generic_exception_domain

/-- The count and the cap decide each verdict, and no input makes the judgement fail. -/
theorem judgeByTable (count : U32) (cap : Option U32) :
    judge count cap ⦃ v =>
      (v = Verdict.Unlocked ↔ cap = none ∧ 0 < count.val) ∧
      (v = Verdict.Stale ↔ count.val = 0 ∧ ∃ c, cap = some c) ∧
      (v = Verdict.Growth ↔ 0 < count.val ∧ ∃ c, cap = some c ∧ c.val < count.val) ∧
      (v = Verdict.Tighten ↔ 0 < count.val ∧ ∃ c, cap = some c ∧ count.val < c.val) ⦄ := by
  cases cap with
  | none =>
    by_cases h : count > 0#u32
    · have positive : 0 < count.val := by scalar_tac
      simp [judge, h, positive]
    · have zero : count.val = 0 := by scalar_tac
      simp [judge, h, zero]
  | some c =>
    by_cases hz : count = 0#u32
    · simp [judge, hz]
    · have positive : 0 < count.val := by scalar_tac
      have nonzero : count.val ≠ 0 := by scalar_tac
      by_cases hg : count > c
      · have above : c.val < count.val := by scalar_tac
        have notBelow : ¬ count.val < c.val := by scalar_tac
        simp [judge, hz, hg, positive, nonzero, above, notBelow]
      · have notAbove : ¬ c.val < count.val := by scalar_tac
        by_cases hl : count < c
        · have below : count.val < c.val := by scalar_tac
          simp [judge, hz, hg, hl, positive, nonzero, notAbove, below]
        · have notBelow : ¬ count.val < c.val := by scalar_tac
          simp [judge, hz, hg, hl, positive, nonzero, notAbove, notBelow]

/-- A file passes exactly when it does not break the ratchet. -/
theorem cleanIffHolds (count : U32) (cap : Option U32) :
    judge count cap ⦃ v => v = Verdict.Clean ↔ ¬ Breaks count.val (cap.map (·.val)) ⦄ := by
  refine WP.spec_mono (judgeByTable count cap) ?_
  rintro v ⟨hu, hs, hg, ht⟩
  cases cap with
  | none => cases v <;> simp_all [Breaks]
  | some c => cases v <;> simp_all [Breaks] <;> scalar_tac

/-- A change is refused exactly when the total of the lock goes up. -/
theorem grewIffAbove (base candidate : U64) :
    lock_grew base candidate ⦃ r => r = true ↔ base.val < candidate.val ⦄ := by
  unfold lock_grew
  simp only [WP.spec_ok]
  simp

end GenericException
