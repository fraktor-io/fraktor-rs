-- SPDX-License-Identifier: Apache-2.0
import CrateMaturity.Spec
import CrateMaturity.Funs

namespace CrateMaturity
open Aeneas Aeneas.Std Result crate_boundary_domain.maturity

/-- Every call succeeds and the level satisfies the matrix rubric for all three layer
choices and all counts, including zero suites and counts at the limit of U32. -/
theorem classify_contract (layers : Layers) (coverage : Coverage) (examples : Std.U32) :
    classify layers coverage examples ⦃ level =>
      Spec.contractHolds layers coverage.green.val coverage.counted.val examples.val level ⦄ := by
  cases layers with
  | DomainOnly | Partial => simp [classify, Spec.contractHolds]
  | Bundled =>
    simp only [classify, BETA_EXAMPLES, USABLE_EXAMPLES, USABLE_COVERAGE_PERCENT,
      gt_iff_lt, ge_iff_le, UScalar.lt_equiv, UScalar.le_equiv, UScalar.ofNatCore_val_eq]
    split
    · simp [Spec.contractHolds]
      agrind
    split
    · simp only [lift, bind_ok, Aeneas.Std.bind_assoc]
      step as ⟨green, hgreen⟩
      step as ⟨threshold, hthreshold⟩
      simp only [decide_eq_true_eq, hgreen, hthreshold, core.convert.num.FromU64U32.from_val_eq]
      simp only [show coverage.green.val * 100 = 2 * coverage.green.val * 50 by rw [Nat.mul_comm 2, Nat.mul_assoc],
        Nat.mul_le_mul_right_iff (by decide : 0 < 50)]
      split_ifs <;> simp [Spec.contractHolds] <;> agrind
    · simp [Spec.contractHolds]
      agrind

end CrateMaturity
