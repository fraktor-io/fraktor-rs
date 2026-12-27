import Mathlib.Tactic.NormNum
import Mathlib.Tactic.Positivity
import RestartHistory.Funs
import RestartHistory.Proofs
import BackoffOptions.Spec

/-! Proofs about `BackoffResetPolicy::resolve`
(`crates/actor/kernel-domain/src/pattern/backoff_reset_policy.rs`, #3040), against the Spec written
from Apache Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala`:

| `BackoffOptions.scala` | theorem |
|---|---|
| `:381-388`, `:428-435`, the four `require` calls in order | `resolve_refines`, `outcome_unique` |
| `:383`, `:430`, the bounds of the random factor | `is_unit_factor_refines`, `one_is_the_largest_factor`, `negative_zero_is_a_factor` |
| `:361`, `:415`, the default reset | `default_resets_after_the_minimum_backoff`, `default_reset_is_never_refused` |
| `:387`, `:434`, a manual reset has no check | `manual_reset_is_kept`, `manual_reset_is_never_refused` |

No theorem has a hypothesis about the inputs: the durations are any `Duration` and the factor is any
64 bits, NaN and the infinities among them. -/

namespace BackoffOptions.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain BackoffOptions.Spec
open pattern.backoff_reset_policy pattern.backoff_options_rejection

/-! ## The Rust values read as those of the Spec -/

def absReset : BackoffResetPolicy → Reset
  | .Manual => .manual
  | .Auto resetBackoff => .auto resetBackoff.toNanos

def absOptions (configured : Option BackoffResetPolicy) (min max : core.time.Duration)
    (bits : Std.U64) : Options :=
  { reset := configured.map absReset
    minBackoff := min.toNanos
    maxBackoff := max.toNanos
    randomFactor := .ofBits bits.val }

def absOutcome : core.result.Result BackoffResetPolicy BackoffOptionsRejection → Outcome
  | .Ok policy => .accepted (absReset policy)
  | .Err .ZeroMinBackoff => .minBackoffRefused
  | .Err .MaxBackoffBelowMin => .maxBackoffRefused
  | .Err .RandomFactorOutOfRange => .randomFactorRefused
  | .Err (.ResetBackoffOutOfRange resetBackoff) => .resetBackoffRefused resetBackoff.toNanos

/-! ## The random factor -/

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

private theorem scaled_eq_zero (e f : Nat) :
    (if e = 0 then f else 2 ^ 52 + f) * 2 ^ max e 1 = 0 ↔ e = 0 ∧ f = 0 := by
  rw [Nat.mul_eq_zero, or_iff_left (Nat.two_pow_pos _).ne']
  split <;> scalar_tac

/-- The bits up to those of `1.0`, and those of `-0.0`, are the numbers from 0 to 1. -/
theorem unit_interval_iff_bits (bits : Nat) (h : bits < 2 ^ 64) :
    (Double.ofBits bits).InUnitInterval ↔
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
    split <;> simp only [Double.InUnitInterval, false_iff] <;> scalar_tac
  · simp only [hinf, ite_false, Double.InUnitInterval]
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

private theorem is_unit_factor_ok (bits : Std.U64) :
    ∃ r, BackoffResetPolicy.is_unit_factor bits = ok r ∧
      (r = true ↔ (Double.ofBits bits.val).InUnitInterval) := by
  rw [unit_interval_iff_bits _ bits.hBounds]
  unfold BackoffResetPolicy.is_unit_factor ONE_BITS NEGATIVE_ZERO_BITS
  split
  · exact ⟨_, rfl, iff_of_true rfl (by scalar_tac)⟩
  · refine ⟨_, rfl, ?_⟩
    rw [decide_eq_true_eq]
    scalar_tac

theorem is_unit_factor_refines (bits : Std.U64) :
    BackoffResetPolicy.is_unit_factor bits ⦃ r =>
      r = true ↔ (Double.ofBits bits.val).InUnitInterval ⦄ := by
  obtain ⟨r, hr, hiff⟩ := is_unit_factor_ok bits
  rw [hr, WP.spec_ok]
  exact hiff

set_option exponentiation.threshold 1100 in
/-- `1.0` is accepted, and the next number above it is not. -/
theorem one_is_the_largest_factor :
    Double.ofBits 0x3FF0000000000000 = .finite 1 ∧
      ¬(Double.ofBits 0x3FF0000000000001).InUnitInterval := by
  refine ⟨?_, by rw [unit_interval_iff_bits _ (by decide)]; decide⟩
  simp only [Double.ofBits]
  norm_num

set_option exponentiation.threshold 1100 in
/-- `-0.0` is the number 0, and the next number below it is refused. -/
theorem negative_zero_is_a_factor :
    Double.ofBits 0x8000000000000000 = .finite 0 ∧
      ¬(Double.ofBits 0x8000000000000001).InUnitInterval := by
  refine ⟨?_, by rw [unit_interval_iff_bits _ (by decide)]; decide⟩
  simp only [Double.ofBits]
  norm_num

/-! ## The order of the checks -/

private theorem partial_cmp_lt (a b : core.time.Duration) :
    core.cmp.PartialOrd.lt.trait_default core.time.Duration.Insts.CoreCmpPartialOrdDuration a b
      = ok (decide (a.toNanos < b.toNanos)) := by
  have ha := a.nanos_lt
  have hb := b.nanos_lt
  simp only [core.cmp.PartialOrd.lt.trait_default, core.cmp.PartialOrd.lt.default,
    core.cmp.PartialOrd.lt_body, core.time.Duration.Insts.CoreCmpPartialOrdDuration.partial_cmp,
    bind_tc_ok]
  congr 1
  rw [decide_eq_decide]
  unfold core.time.Duration.toNanos
  split_ifs <;> simp <;> scalar_tac

private theorem is_zero_toNanos (d : core.time.Duration) :
    core.time.Duration.is_zero d = ok (decide (d.toNanos = 0)) := by
  simp [core.time.Duration.is_zero, core.time.Duration.toNanos]

/- Informal: the four checks are read one after the other. Each branch that leaves early knows that
the earlier conditions hold, which is what the Spec asks of its outcome. -/
/-- `resolve` always returns, and its result is the outcome of the four `require` calls. -/
theorem resolve_refines (configured : Option BackoffResetPolicy) (min max : core.time.Duration)
    (bits : Std.U64) :
    BackoffResetPolicy.resolve configured min max bits ⦃ r =>
      (absOutcome r).IsOf (absOptions configured min max bits) ⦄ := by
  obtain ⟨unit, hunit, hiff⟩ := is_unit_factor_ok bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok, decide_eq_true_eq]
  by_cases hmin : min.toNanos = 0
  · simp [hmin, WP.spec_ok, absOutcome, Outcome.IsOf, absOptions, Options.MinPositive]
  have hpos : 0 < min.toNanos := Nat.pos_of_ne_zero hmin
  by_cases hmax : max.toNanos < min.toNanos
  · simp [hmin, hpos, hmax, WP.spec_ok, absOutcome, Outcome.IsOf, absOptions,
      Options.MinPositive, Options.MaxNotBelowMin]
  have hle : min.toNanos ≤ max.toNanos := Nat.not_lt.mp hmax
  cases unit with
  | false =>
    have hbad := mt hiff.mpr Bool.false_ne_true
    simp [hmin, hpos, hmax, hle, hbad, WP.spec_ok, absOutcome, Outcome.IsOf, absOptions,
      Options.MinPositive, Options.MaxNotBelowMin, Options.FactorInRange]
  | true =>
    have hgood := hiff.mp rfl
    rcases configured with _ | _ | reset
    · simp [hmin, hpos, hmax, hle, hgood, WP.spec_ok, absOutcome, Outcome.IsOf, absOptions,
        Options.MinPositive, Options.MaxNotBelowMin, Options.FactorInRange, Options.ResetInRange,
        Options.backoffReset, absReset]
    · simp [hmin, hpos, hmax, hle, hgood, WP.spec_ok, absOutcome, Outcome.IsOf, absOptions,
        Options.MinPositive, Options.MaxNotBelowMin, Options.FactorInRange, Options.ResetInRange,
        Options.backoffReset, absReset]
    · by_cases hlow : reset.toNanos < min.toNanos <;>
        by_cases hhigh : max.toNanos < reset.toNanos <;>
        simp [hmin, hpos, hmax, hle, hgood, hlow, hhigh, WP.spec_ok, absOutcome, Outcome.IsOf,
          absOptions, Options.MinPositive, Options.MaxNotBelowMin, Options.FactorInRange,
          Options.ResetInRange, Options.backoffReset, absReset]
      scalar_tac

/-- The options have one outcome, so `resolve_refines` fixes the answer of `resolve`. -/
theorem outcome_unique (o : Options) (a b : Outcome) (ha : a.IsOf o) (hb : b.IsOf o) : a = b := by
  cases a <;> cases b <;> (simp only [Outcome.IsOf] at ha hb; grind)

/-! ## The default and the manual reset -/

/-- Accepted options without a configured reset reset the count after the minimum backoff. -/
theorem default_resets_after_the_minimum_backoff (min max : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve none min max bits ⦃ r =>
      ∀ policy, r = .Ok policy → policy = .Auto min ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_unit_factor_ok bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

theorem default_reset_is_never_refused (min max reset : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve none min max bits ⦃ r =>
      r ≠ .Err (.ResetBackoffOutOfRange reset) ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_unit_factor_ok bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

theorem manual_reset_is_kept (min max : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve (some .Manual) min max bits ⦃ r =>
      ∀ policy, r = .Ok policy → policy = .Manual ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_unit_factor_ok bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

theorem manual_reset_is_never_refused (min max reset : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve (some .Manual) min max bits ⦃ r =>
      r ≠ .Err (.ResetBackoffOutOfRange reset) ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_unit_factor_ok bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

/-! ## Negative controls -/

/-- With a zero minimum and a factor that is not a number, Pekko names the minimum. -/
theorem refutes_mutant_factor_first : ¬∀ o, (mutantFactorFirst o).IsOf o := by
  intro h
  have := h ⟨none, 0, 0, .nan⟩
  simp [mutantFactorFirst, Outcome.IsOf, Options.FactorInRange, Double.InUnitInterval,
    Options.MinPositive] at this

theorem refutes_mutant_manual_default : ¬∀ o, mutantManualDefault o = o.backoffReset := by
  intro h
  have := h ⟨none, 1, 1, .finite 0⟩
  simp [mutantManualDefault, Options.backoffReset] at this

theorem refutes_mutant_exclusive_one :
    ¬∀ bits < 2 ^ 64, mutantExclusiveOne bits = true ↔ (Double.ofBits bits).InUnitInterval := by
  intro h
  have := h 0x3FF0000000000000 (by decide)
  rw [unit_interval_iff_bits _ (by decide)] at this
  simp [mutantExclusiveOne] at this

theorem refutes_mutant_refuses_negative_zero :
    ¬∀ bits < 2 ^ 64,
      mutantRefusesNegativeZero bits = true ↔ (Double.ofBits bits).InUnitInterval := by
  intro h
  have := h 0x8000000000000000 (by decide)
  rw [unit_interval_iff_bits _ (by decide)] at this
  simp [mutantRefusesNegativeZero] at this

end BackoffOptions.Proofs
