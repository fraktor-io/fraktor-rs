-- SPDX-License-Identifier: Apache-2.0
import LeanLayer1.Funs

open Aeneas Aeneas.Std Result

namespace lean_layer1_domain

/-- The job uses the host tree exactly when it is present, sealed for the job's key, and unchanged
since the seal. -/
theorem use_iff_verified (p : Probe) :
    decide p = ok Decision.Use ↔ p.present = true ∧ p.key_matches = true ∧ p.digest_matches = true := by
  rcases p with ⟨present, keyMatches, digestMatches⟩
  cases present <;> cases keyMatches <;> cases digestMatches <;> simp [decide]

/-- Any other probe falls back to the `actions/cache` path and names the first fact that failed. -/
theorem absent_falls_back (keyMatches digestMatches : Bool) :
    decide ⟨false, keyMatches, digestMatches⟩ = ok Decision.Missing := rfl

theorem other_key_falls_back (digestMatches : Bool) :
    decide ⟨true, false, digestMatches⟩ = ok Decision.KeyMismatch := rfl

theorem changed_tree_falls_back : decide ⟨true, true, false⟩ = ok Decision.DigestMismatch := rfl

/-- No quota leaves Lean's default thread count. -/
theorem unlimited_keeps_default : lean_threads Quota.Unlimited = ok none := rfl

theorem zero_period_keeps_default (quota : Std.U64) : lean_threads (Quota.Limited quota 0#u64) = ok none := by
  simp [lean_threads]

/-- A quota sets the whole CPUs it grants, and at least one thread. -/
theorem threads_are_whole_cpus (quota period : Std.U64) (pos : 0 < period.val) :
    lean_threads (Quota.Limited quota period) ⦃ out =>
      ∃ n, out = some n ∧ n.val = max 1 (quota.val / period.val) ⦄ := by
  have nonzero : period ≠ 0#u64 := by
    intro zero
    subst zero
    simp at pos
  unfold lean_threads
  simp only [nonzero, ↓reduceIte]
  step as ⟨whole, hwhole⟩
  split
  · rename_i zero
    have hzero : whole.val = 0 := by simp [zero]
    simp only [WP.spec_ok]
    refine ⟨1#u64, rfl, ?_⟩
    agrind
  · rename_i nonzero_whole
    have hpos : whole.val ≠ 0 := by
      intro h
      apply nonzero_whole
      scalar_tac
    simp only [WP.spec_ok]
    refine ⟨whole, rfl, ?_⟩
    rw [hwhole] at hpos ⊢
    exact (Nat.max_eq_right (Nat.one_le_iff_ne_zero.mpr hpos)).symm

end lean_layer1_domain
