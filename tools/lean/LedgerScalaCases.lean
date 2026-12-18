-- SPDX-License-Identifier: Apache-2.0
import LedgerScalaCases.Funs

open Aeneas Aeneas.Std Result
open ledger_scala_cases_domain

namespace LedgerScalaCases

/-- The declaration scan of a line of `chars` characters may examine `steps` characters exactly
when `steps ≤ 8 * chars + 7`: eight per character, rounded down to whole groups of eight. The
scan stops at the first examination this rejects, so it never examines more than
`8 * chars + 8` characters of the line. -/
theorem within_bound_spec (steps chars : Std.Usize) :
    bound.within_bound steps chars ⦃ b => b = decide (steps.val ≤ 8 * chars.val + 7) ⦄ := by
  unfold bound.within_bound
  simp only [bound.STEPS_PER_CHARACTER]
  step as ⟨q, hq⟩
  have h8 : (8#usize).val = 8 := by rfl
  try simp only [h8] at hq
  have key : q ≤ chars ↔ steps.val ≤ 8 * chars.val + 7 := by
    rw [UScalar.le_equiv, hq]
    first
      | exact Nat.div_le_iff_le_mul_add_pred (by decide)
      | agrind
  simp only [WP.spec_ok]
  exact decide_eq_decide.mpr key

end LedgerScalaCases
