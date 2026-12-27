import RestartHistory.Funs
import RestartHistory.Proofs
import BackoffFactorRange.Proofs
import BackoffOptions.Spec

/-! Proofs about `BackoffResetPolicy::resolve`
(`crates/actor/kernel-domain/src/pattern/backoff_reset_policy.rs`, #3040), against the Spec translated
from `crates/actor/kernel/specs/interface/backoff_options_contract.qnt`:

| `backoff_options_contract.qnt` | theorem |
|---|---|
| the action `build` with `built`, and the invariants `refusalNamesTheFirstBrokenRule` and `acceptedOptionsBreakNoRule` | `resolve_refines`, `outcome_unique` |
| `backoffReset` of `Unset`, and the invariant `acceptedResetIsTheConfiguredOne` | `default_resets_after_the_minimum_backoff`, `default_reset_is_never_refused` |
| `resetHolds` of `ManualReset`, and the same invariant | `manual_reset_is_kept`, `manual_reset_is_never_refused` |
| `mutantChecksFactorFirst` | `refutes_mutant_checks_factor_first` |
| `mutantDefaultsToManualReset` | `refutes_mutant_defaults_to_manual_reset` |
| `mutantIgnoresResetBounds` | `refutes_mutant_ignores_reset_bounds` |

The range of the factor, `isInUnitInterval`, is proved in `BackoffFactorRange.Proofs`. No theorem has a
hypothesis about the inputs: the durations are any `Duration` and the factor is any 64 bits, NaN and
the infinities among them. -/

namespace BackoffOptions.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain BackoffOptions.Spec
open pattern.backoff_reset_policy pattern.backoff_options_rejection
open BackoffFactorRange.Spec (Double)
open BackoffFactorRange.Proofs (is_random_factor_returns)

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
/-- `resolve` always returns, and its result is the one that the invariants of the contract allow. -/
theorem resolve_refines (configured : Option BackoffResetPolicy) (min max : core.time.Duration)
    (bits : Std.U64) :
    BackoffResetPolicy.resolve configured min max bits ⦃ r =>
      (absOutcome r).IsOf (absOptions configured min max bits) ⦄ := by
  obtain ⟨unit, hunit, hiff⟩ := is_random_factor_returns bits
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
  obtain ⟨unit, hunit, -⟩ := is_random_factor_returns bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

theorem default_reset_is_never_refused (min max reset : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve none min max bits ⦃ r =>
      r ≠ .Err (.ResetBackoffOutOfRange reset) ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_random_factor_returns bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

theorem manual_reset_is_kept (min max : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve (some .Manual) min max bits ⦃ r =>
      ∀ policy, r = .Ok policy → policy = .Manual ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_random_factor_returns bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

theorem manual_reset_is_never_refused (min max reset : core.time.Duration) (bits : Std.U64) :
    BackoffResetPolicy.resolve (some .Manual) min max bits ⦃ r =>
      r ≠ .Err (.ResetBackoffOutOfRange reset) ⦄ := by
  obtain ⟨unit, hunit, -⟩ := is_random_factor_returns bits
  unfold BackoffResetPolicy.resolve
  simp only [is_zero_toNanos, partial_cmp_lt, hunit, bind_ok]
  split_ifs <;> simp [WP.spec_ok]

/-! ## Negative controls -/

/-- With a zero minimum and a factor that is not a number, the refusal names the minimum. -/
theorem refutes_mutant_checks_factor_first : ¬∀ o, (mutantChecksFactorFirst o).IsOf o := by
  intro h
  have := h ⟨none, 0, 0, .nan⟩
  simp [mutantChecksFactorFirst, Outcome.IsOf, Options.FactorInRange, Double.IsInUnitInterval,
    Double.IsAtMost, Options.MinPositive] at this

theorem refutes_mutant_defaults_to_manual_reset :
    ¬∀ o, mutantDefaultsToManualReset o = o.backoffReset := by
  intro h
  have := h ⟨none, 1, 1, .finite 0⟩
  simp [mutantDefaultsToManualReset, Options.backoffReset] at this

/-- An automatic reset above the maximum backoff is refused. -/
theorem refutes_mutant_ignores_reset_bounds : ¬∀ o, (mutantIgnoresResetBounds o).IsOf o := by
  intro h
  have := h ⟨some (.auto 2), 1, 1, .finite 0⟩
  simp [mutantIgnoresResetBounds, Outcome.IsOf, Options.FactorInRange, Double.IsInUnitInterval,
    Double.IsAtMost, Options.MinPositive, Options.MaxNotBelowMin, Options.ResetInRange,
    Options.backoffReset] at this

end BackoffOptions.Proofs
