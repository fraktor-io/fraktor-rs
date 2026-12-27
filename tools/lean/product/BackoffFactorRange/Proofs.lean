import Mathlib.Tactic.NormNum
import Mathlib.Tactic.Positivity
import RestartHistory.Funs
import BackoffFactorRange.Spec

/-! Proofs about `BackoffFactor` (`crates/actor/kernel-domain/src/pattern/backoff_factor.rs`, #3040),
against the Spec translated from two contracts of `crates/actor/kernel/specs/interface/`:

| `backoff_options_contract.qnt` | theorem |
|---|---|
| `isInUnitInterval`, and its use in the invariants `refusalNamesTheFirstBrokenRule` and `acceptedOptionsBreakNoRule` | `is_random_factor_refines`, `unit_interval_iff_bits` |
| `isNumberFromZeroToOne`: `One` and `JustAboveOne` | `one_is_the_largest_random_factor` |
| `isNumberFromZeroToOne`: `MinusZero` and `JustBelowZero` | `minus_zero_is_a_random_factor` |
| `isNumberFromZeroToOne`: `NotANumber` | `nan_is_no_factor` |
| `mutantExcludesOne` | `refutes_mutant_excludes_one_as_random_factor` |
| `mutantRefusesMinusZero` | `refutes_mutant_refuses_minus_zero` |
| `mutantAcceptsNotANumber` | `refutes_mutant_accepts_not_a_number_as_random_factor` |

| `circuit_breaker_factors_contract.qnt` | theorem |
|---|---|
| `constructed`, the branch `Refused(ExponentialBackoffFactor)`, and the invariants `refusalNamesTheFirstBrokenRule` and `breakerKeepsAskedFactors` | `is_exponential_backoff_factor_refines`, `from_one_upwards_iff_bits` |
| `constructed`, the branch `Refused(RandomFactor)`, and the same invariants | `is_random_factor_refines` |
| `isNumberFromOneUpwards`: `One` and `JustBelowOne` | `one_is_the_smallest_exponential_backoff_factor` |
| `isNumberFromOneUpwards`: `PlusInfinity` and `MinusInfinity` | `infinity_is_an_exponential_backoff_factor` |
| `isNumberFromOneUpwards`, `isNumberFromZeroToOne`: `NotANumber` | `nan_is_no_factor` |
| `mutantExcludesOne` | `refutes_mutant_excludes_one` |
| `mutantRefusesInfinity` | `refutes_mutant_refuses_infinity` |
| `mutantAcceptsNotANumber` | `refutes_mutant_accepts_not_a_number` |

A factor is any 64 bits, NaN and the infinities among them, so no theorem leaves out an input. -/

namespace BackoffFactorRange.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain BackoffFactorRange.Spec
open pattern.backoff_factor

/-! ## The size of a number and its bits -/

private theorem one_le_magnitude (n : Nat) : (1 ≤ (n : ℚ) / 2 ^ 1075) ↔ 2 ^ 1075 ≤ n := by
  rw [one_le_div (by positivity)]
  exact_mod_cast Iff.rfl

private theorem magnitude_le_one (n : Nat) : ((n : ℚ) / 2 ^ 1075 ≤ 1) ↔ n ≤ 2 ^ 1075 := by
  rw [div_le_one (by positivity)]
  exact_mod_cast Iff.rfl

private theorem magnitude_nonneg (n : Nat) : (0 : ℚ) ≤ (n : ℚ) / 2 ^ 1075 := by positivity

private theorem neg_magnitude_nonneg (n : Nat) : (0 ≤ -((n : ℚ) / 2 ^ 1075)) ↔ n = 0 := by
  rw [neg_nonneg]
  constructor
  · intro h
    have h0 := le_antisymm h (magnitude_nonneg n)
    rw [div_eq_zero_iff] at h0
    rcases h0 with h0 | h0
    · exact_mod_cast h0
    · exact absurd h0 (by positivity)
  · rintro rfl; simp

set_option exponentiation.threshold 1100 in
/- Informal: below exponent 1023 the significand, which is below 2^53, is scaled by at most
2^1022. At 1023 the scale is 2^1023 and leaves room for the leading one alone. Above, the leading
one is already too large. -/
private theorem scaled_le (e f : Nat) (hf : f < 2 ^ 52) :
    (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1 ≤ 2 ^ 1075 ↔ e * 2 ^ 52 + f ≤ 1023 * 2 ^ 52 := by
  have hsig : (if e = 0 then f else 2 ^ 52 + f) < 2 ^ 53 := by split <;> scalar_tac
  rcases Nat.lt_trichotomy e 1023 with h | h | h
  · have hmax : max e 1 ≤ 1022 := by scalar_tac
    have hle : (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1 ≤ 2 ^ 53 * 2 ^ 1022 :=
      Nat.mul_le_mul hsig.le (Nat.pow_le_pow_right (by decide) hmax)
    rw [← pow_add] at hle
    exact iff_of_true hle (by scalar_tac)
  · subst h
    have hpow : (2 : Nat) ^ 1075 = 2 ^ 52 * 2 ^ 1023 := by rw [← pow_add]
    simp only [show ¬(1023 = 0) by decide, ite_false, show max 1023 1 = 1023 by decide]
    rw [hpow, Nat.mul_le_mul_right_iff (Nat.two_pow_pos 1023)]
    scalar_tac
  · have hmax : 1024 ≤ max e 1 := by scalar_tac
    have h0 : ¬e = 0 := by scalar_tac
    have hlt : 2 ^ 1075 < (2 ^ 52 + f) * 2 ^ max e 1 :=
      calc 2 ^ 1075 < 2 ^ 52 * 2 ^ 1024 := by
            rw [← pow_add]; exact Nat.pow_lt_pow_right (by decide) (by decide)
        _ ≤ (2 ^ 52 + f) * 2 ^ max e 1 :=
            Nat.mul_le_mul (Nat.le_add_right _ _) (Nat.pow_le_pow_right (by decide) hmax)
    simp only [h0, ite_false]
    exact iff_of_false (Nat.not_le.mpr hlt) (by scalar_tac)

set_option exponentiation.threshold 1100 in
private theorem le_scaled (e f : Nat) (hf : f < 2 ^ 52) :
    2 ^ 1075 ≤ (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1 ↔ 1023 * 2 ^ 52 ≤ e * 2 ^ 52 + f := by
  have hsig : (if e = 0 then f else 2 ^ 52 + f) < 2 ^ 53 := by split <;> scalar_tac
  by_cases h : e < 1023
  · have hmax : max e 1 ≤ 1022 := by scalar_tac
    have hlt : (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1 < 2 ^ 53 * 2 ^ 1022 :=
      Nat.mul_lt_mul_of_lt_of_le hsig (Nat.pow_le_pow_right (by decide) hmax)
        (Nat.two_pow_pos 1022)
    rw [← pow_add] at hlt
    exact iff_of_false (Nat.not_le.mpr hlt) (by scalar_tac)
  · have hmax : 1023 ≤ max e 1 := by scalar_tac
    have h0 : ¬e = 0 := by scalar_tac
    have hle : 2 ^ 1075 ≤ (2 ^ 52 + f) * 2 ^ max e 1 :=
      calc 2 ^ 1075 = 2 ^ 52 * 2 ^ 1023 := by rw [← pow_add]
        _ ≤ (2 ^ 52 + f) * 2 ^ max e 1 :=
            Nat.mul_le_mul (Nat.le_add_right _ _) (Nat.pow_le_pow_right (by decide) hmax)
    simp only [h0, ite_false]
    exact iff_of_true hle (by scalar_tac)

private theorem scaled_eq_zero (e f : Nat) :
    (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1 = 0 ↔ e = 0 ∧ f = 0 := by
  rw [Nat.mul_eq_zero, or_iff_left (Nat.two_pow_pos _).ne']
  split <;> scalar_tac

/-- The bits up to those of `1.0`, and those of `-0.0`, are the numbers from 0 to 1. -/
theorem unit_interval_iff_bits (bits : Nat) (h : bits < 2 ^ 64) :
    (Double.ofBits bits).IsInUnitInterval ↔
      bits ≤ 0x3FF0000000000000 ∨ bits = 0x8000000000000000 := by
  have hf : bits % 2 ^ 52 < 2 ^ 52 := Nat.mod_lt _ (by decide)
  have hparts : bits = bits / 2 ^ 63 % 2 * 2 ^ 63 +
      (bits / 2 ^ 52 % 2 ^ 11 * 2 ^ 52 + bits % 2 ^ 52) := by scalar_tac
  have he : bits / 2 ^ 52 % 2 ^ 11 < 2 ^ 11 := Nat.mod_lt _ (by decide)
  have hs : bits / 2 ^ 63 % 2 < 2 := Nat.mod_lt _ (by decide)
  unfold Double.ofBits
  generalize bits / 2 ^ 63 % 2 = s at *
  generalize bits / 2 ^ 52 % 2 ^ 11 = e at *
  generalize bits % 2 ^ 52 = f at *
  subst hparts
  by_cases hinf : e = 2047
  · simp only [hinf, ite_true]
    split
    · cases hd : decide (s = 1) <;> simp [Double.IsInUnitInterval, Double.IsAtMost] <;> scalar_tac
    · simp only [Double.IsInUnitInterval, Double.IsAtMost, false_and, false_iff]
      scalar_tac
  · simp only [hinf, ite_false, Double.IsInUnitInterval, Double.IsAtMost]
    by_cases hneg : s = 1
    · simp only [hneg, ite_true, neg_magnitude_nonneg, scaled_eq_zero]
      constructor
      · rintro ⟨⟨rfl, rfl⟩, -⟩; right; decide
      · intro hb
        have h0 : e = 0 ∧ f = 0 := by constructor <;> scalar_tac
        obtain ⟨rfl, rfl⟩ := h0
        simp
    · have h0 : s = 0 := by scalar_tac
      simp only [h0, magnitude_nonneg, true_and, magnitude_le_one, scaled_le e f hf,
        show ¬(0 = 1) by decide, ite_false]
      scalar_tac

set_option exponentiation.threshold 1100 in
/-- The bits from those of `1.0` to those of the positive infinity are the numbers from 1 upwards. -/
theorem from_one_upwards_iff_bits (bits : Nat) (h : bits < 2 ^ 64) :
    (Double.ofBits bits).IsFromOneUpwards ↔
      0x3FF0000000000000 ≤ bits ∧ bits ≤ 0x7FF0000000000000 := by
  have hf : bits % 2 ^ 52 < 2 ^ 52 := Nat.mod_lt _ (by decide)
  have hparts : bits = bits / 2 ^ 63 % 2 * 2 ^ 63 +
      (bits / 2 ^ 52 % 2 ^ 11 * 2 ^ 52 + bits % 2 ^ 52) := by scalar_tac
  have he : bits / 2 ^ 52 % 2 ^ 11 < 2 ^ 11 := Nat.mod_lt _ (by decide)
  have hs : bits / 2 ^ 63 % 2 < 2 := Nat.mod_lt _ (by decide)
  unfold Double.ofBits
  generalize bits / 2 ^ 63 % 2 = s at *
  generalize bits / 2 ^ 52 % 2 ^ 11 = e at *
  generalize bits % 2 ^ 52 = f at *
  subst hparts
  by_cases hinf : e = 2047
  · simp only [hinf, ite_true]
    split
    · cases hd : decide (s = 1) <;> simp [Double.IsFromOneUpwards, Double.IsAtMost] <;>
        simp at hd <;> scalar_tac
    · simp only [Double.IsFromOneUpwards, Double.IsAtMost, false_iff]
      scalar_tac
  · simp only [hinf, ite_false, Double.IsFromOneUpwards, Double.IsAtMost]
    by_cases hneg : s = 1
    · have hnn := magnitude_nonneg ((if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1)
      simp only [hneg, ite_true]
      exact iff_of_false (fun hle => absurd (hle.trans (neg_nonpos.mpr hnn)) (by decide))
        (by scalar_tac)
    · have h0 : s = 0 := by scalar_tac
      simp only [h0, one_le_magnitude, le_scaled e f hf, show ¬(0 = 1) by decide, ite_false]
      scalar_tac

/-! ## The two checks -/

/-- `is_random_factor` always returns, and tells the numbers from 0 to 1. -/
theorem is_random_factor_returns (bits : Std.U64) :
    ∃ r, BackoffFactor.is_random_factor bits = ok r ∧
      (r = true ↔ (Double.ofBits bits.val).IsInUnitInterval) := by
  rw [unit_interval_iff_bits _ bits.hBounds]
  unfold BackoffFactor.is_random_factor ONE_BITS NEGATIVE_ZERO_BITS
  split
  · exact ⟨_, rfl, iff_of_true rfl (by scalar_tac)⟩
  · refine ⟨_, rfl, ?_⟩
    rw [decide_eq_true_eq]
    scalar_tac

/-- `is_exponential_backoff_factor` always returns, and tells the numbers from 1 upwards. -/
theorem is_exponential_backoff_factor_returns (bits : Std.U64) :
    ∃ r, BackoffFactor.is_exponential_backoff_factor bits = ok r ∧
      (r = true ↔ (Double.ofBits bits.val).IsFromOneUpwards) := by
  rw [from_one_upwards_iff_bits _ bits.hBounds]
  unfold BackoffFactor.is_exponential_backoff_factor ONE_BITS INFINITY_BITS
  split
  · refine ⟨_, rfl, ?_⟩
    rw [decide_eq_true_eq]
    scalar_tac
  · exact ⟨_, rfl, iff_of_false Bool.false_ne_true (by scalar_tac)⟩

theorem is_random_factor_refines (bits : Std.U64) :
    BackoffFactor.is_random_factor bits ⦃ r =>
      r = true ↔ (Double.ofBits bits.val).IsInUnitInterval ⦄ := by
  obtain ⟨r, hr, hiff⟩ := is_random_factor_returns bits
  rw [hr, WP.spec_ok]
  exact hiff

theorem is_exponential_backoff_factor_refines (bits : Std.U64) :
    BackoffFactor.is_exponential_backoff_factor bits ⦃ r =>
      r = true ↔ (Double.ofBits bits.val).IsFromOneUpwards ⦄ := by
  obtain ⟨r, hr, hiff⟩ := is_exponential_backoff_factor_returns bits
  rw [hr, WP.spec_ok]
  exact hiff

theorem from_bits_keeps_the_bits (bits : Std.U64) :
    BackoffFactor.from_bits bits ⦃ factor => factor = bits ⦄ := by
  simp [BackoffFactor.from_bits, WP.spec_ok]

/-! ## The numbers next to the bounds -/

/-- Both checks refuse every NaN, whatever its other bits are. -/
theorem nan_is_no_factor (bits : Std.U64) (h : Double.ofBits bits.val = .nan) :
    BackoffFactor.is_random_factor bits = ok false ∧
      BackoffFactor.is_exponential_backoff_factor bits = ok false := by
  obtain ⟨r, hr, hiff⟩ := is_random_factor_returns bits
  obtain ⟨g, hg, hgiff⟩ := is_exponential_backoff_factor_returns bits
  rw [h] at hiff hgiff
  simp only [Double.IsInUnitInterval, Double.IsFromOneUpwards, Double.IsAtMost, false_and,
    iff_false, Bool.not_eq_true] at hiff hgiff
  rw [hr, hg, hiff, hgiff]
  exact ⟨rfl, rfl⟩

set_option exponentiation.threshold 1100 in
/-- `1.0` is a random factor, and the next number above it is not. -/
theorem one_is_the_largest_random_factor :
    Double.ofBits 0x3FF0000000000000 = .finite 1 ∧
      (Double.ofBits 0x3FF0000000000000).IsInUnitInterval ∧
      ¬(Double.ofBits 0x3FF0000000000001).IsInUnitInterval := by
  refine ⟨?_, by rw [unit_interval_iff_bits _ (by decide)]; decide,
    by rw [unit_interval_iff_bits _ (by decide)]; decide⟩
  simp only [Double.ofBits]
  norm_num

set_option exponentiation.threshold 1100 in
/-- `-0.0` is the number 0, and the next number below it is no random factor. -/
theorem minus_zero_is_a_random_factor :
    Double.ofBits 0x8000000000000000 = .finite 0 ∧
      (Double.ofBits 0x8000000000000000).IsInUnitInterval ∧
      ¬(Double.ofBits 0x8000000000000001).IsInUnitInterval := by
  refine ⟨?_, by rw [unit_interval_iff_bits _ (by decide)]; decide,
    by rw [unit_interval_iff_bits _ (by decide)]; decide⟩
  simp only [Double.ofBits]
  norm_num

/-- `1.0` is an exponential backoff factor, and the next number below it is not. -/
theorem one_is_the_smallest_exponential_backoff_factor :
    (Double.ofBits 0x3FF0000000000000).IsFromOneUpwards ∧
      ¬(Double.ofBits 0x3FEFFFFFFFFFFFFF).IsFromOneUpwards := by
  constructor <;> rw [from_one_upwards_iff_bits _ (by decide)] <;> decide

/-- The positive infinity is an exponential backoff factor, and the negative one is not. -/
theorem infinity_is_an_exponential_backoff_factor :
    Double.ofBits 0x7FF0000000000000 = .infinity false ∧
      Double.ofBits 0xFFF0000000000000 = .infinity true ∧
      (Double.ofBits 0x7FF0000000000000).IsFromOneUpwards ∧
      ¬(Double.ofBits 0xFFF0000000000000).IsFromOneUpwards := by
  refine ⟨by simp [Double.ofBits], by simp [Double.ofBits], ?_, ?_⟩ <;>
    rw [from_one_upwards_iff_bits _ (by decide)] <;> decide

/-! ## Negative controls -/

theorem refutes_mutant_excludes_one_as_random_factor :
    ¬∀ bits < 2 ^ 64, mutantExcludesOneAsRandomFactor bits = true ↔ (Double.ofBits bits).IsInUnitInterval := by
  intro h
  have := h 0x3FF0000000000000 (by decide)
  rw [unit_interval_iff_bits _ (by decide)] at this
  simp [mutantExcludesOneAsRandomFactor] at this

theorem refutes_mutant_refuses_minus_zero :
    ¬∀ bits < 2 ^ 64, mutantRefusesMinusZero bits = true ↔ (Double.ofBits bits).IsInUnitInterval := by
  intro h
  have := h 0x8000000000000000 (by decide)
  rw [unit_interval_iff_bits _ (by decide)] at this
  simp [mutantRefusesMinusZero] at this

theorem refutes_mutant_accepts_not_a_number_as_random_factor :
    ¬∀ bits < 2 ^ 64, mutantAcceptsNotANumberAsRandomFactor bits = true ↔ (Double.ofBits bits).IsInUnitInterval := by
  intro h
  have := h 0x7FF8000000000000 (by decide)
  rw [unit_interval_iff_bits _ (by decide)] at this
  simp [mutantAcceptsNotANumberAsRandomFactor, Double.ofBits] at this

theorem refutes_mutant_excludes_one :
    ¬∀ bits < 2 ^ 64, mutantExcludesOne bits = true ↔ (Double.ofBits bits).IsFromOneUpwards := by
  intro h
  have := h 0x3FF0000000000000 (by decide)
  rw [from_one_upwards_iff_bits _ (by decide)] at this
  simp [mutantExcludesOne] at this

theorem refutes_mutant_refuses_infinity :
    ¬∀ bits < 2 ^ 64, mutantRefusesInfinity bits = true ↔ (Double.ofBits bits).IsFromOneUpwards := by
  intro h
  have := h 0x7FF0000000000000 (by decide)
  rw [from_one_upwards_iff_bits _ (by decide)] at this
  simp [mutantRefusesInfinity] at this

theorem refutes_mutant_accepts_not_a_number :
    ¬∀ bits < 2 ^ 64, mutantAcceptsNotANumber bits = true ↔ (Double.ofBits bits).IsFromOneUpwards := by
  intro h
  have := h 0x7FF8000000000000 (by decide)
  rw [from_one_upwards_iff_bits _ (by decide)] at this
  simp [mutantAcceptsNotANumber, Double.ofBits] at this

end BackoffFactorRange.Proofs
