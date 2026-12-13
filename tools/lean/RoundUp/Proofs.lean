import HeavyQueueGuard
import RoundUp.Funs

namespace RoundUp.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel

def maxNanos : Nat := (2 ^ 64 - 1) * 1000000000 + 999999999

theorem toNanos_zero (d : core.time.Duration) : d.toNanos = 0 ↔ d.secs.val = 0 ∧ d.nanos.val = 0 := by
  unfold core.time.Duration.toNanos; scalar_tac

theorem ceil_bounds (D T : Nat) (hT : 0 < T) :
    T ∣ D ⌈/⌉ T * T ∧ D ≤ D ⌈/⌉ T * T ∧ D ⌈/⌉ T * T < D + T := by
  rw [Nat.ceilDiv_eq_add_pred_div]
  have h1 := Nat.div_add_mod (D + T - 1) T
  have h2 := Nat.mod_lt (D + T - 1) hT
  rw [Nat.mul_comm] at h1
  refine ⟨Dvd.intro_left _ rfl, ?_⟩
  generalize (D + T - 1) / T * T = m at h1 ⊢
  scalar_tac

theorem round_up_spec (d t : core.time.Duration) :
    kernel.actor.scheduler.round_up.round_up d t ⦃ r =>
      ((d.toNanos = 0 ∨ t.toNanos = 0) → r = d) ∧
      (d.toNanos ≠ 0 → t.toNanos ≠ 0 →
        (d.toNanos ⌈/⌉ t.toNanos * t.toNanos ≤ maxNanos →
          r.toNanos = d.toNanos ⌈/⌉ t.toNanos * t.toNanos ∧ t.toNanos ∣ r.toNanos ∧
          d.toNanos ≤ r.toNanos ∧ r.toNanos < d.toNanos + t.toNanos) ∧
        (maxNanos < d.toNanos ⌈/⌉ t.toNanos * t.toNanos → r.toNanos = maxNanos)) ⦄ := by
  -- Split the zero cases first. The nonzero case rounds to a tick boundary and
  -- splits the result into seconds and nanoseconds before the final range check.
  unfold kernel.actor.scheduler.round_up.round_up
  by_cases hd : d.toNanos = 0
  · simp [core.time.Duration.is_zero, (toNanos_zero d).1 hd, hd]
  have hd' : ¬ (d.secs.val = 0 ∧ d.nanos.val = 0) := mt (toNanos_zero d).2 hd
  by_cases ht : t.toNanos = 0
  · simp [core.time.Duration.is_zero, hd', (toNanos_zero t).1 ht, ht]
  have ht' : ¬ (t.secs.val = 0 ∧ t.nanos.val = 0) := mt (toNanos_zero t).2 ht
  simp [core.time.Duration.is_zero, hd', ht', core.time.Duration.as_nanos]
  step with core.num.U128.div_ceil.spec as ⟨quotient, hquotient⟩
  simp [core.num.U128.saturating_mul, hquotient, kernel.actor.scheduler.round_up.NANOS_PER_SEC]
  step as ⟨secs, hsecs⟩
  step as ⟨nanos, hnanos⟩
  have hnanos_lt : nanos.val < 1000000000 := by scalar_tac
  have hfit : nanos.val ≤ UScalar.max .U32 := by scalar_tac
  step with UScalar.cast_inBounds_spec .U32 nanos hfit as ⟨subsec, hsubsec⟩
  have hsubsec_lt : subsec.val < 1000000000 := hsubsec ▸ hnanos_lt
  have hb := ceil_bounds d.toNanos t.toNanos (by scalar_tac)
  generalize d.toNanos ⌈/⌉ t.toNanos * t.toNanos = q at hsecs hnanos hb ⊢
  rw [U128.max_eq] at hsecs hnanos
  have hconvert : U64.Insts.CoreConvertTryFromU128TryFromIntError.try_from secs =
      if secs.val ≤ UScalar.max .U64 then ok (.Ok (UScalar.cast .U64 secs)) else ok (.Err ()) := rfl
  rw [hconvert]
  by_cases hs : secs.val ≤ UScalar.max .U64
  · rw [ite_eq_left hs, bind_ok]
    have hcast := UScalar.cast_inBounds_spec .U64 secs hs
    have hcast_val : (UScalar.cast .U64 secs).val = secs.val := by simpa [lift, WP.spec_ok] using hcast
    have hsecs_le : secs.val ≤ 2 ^ 64 - 1 := by simpa [U64.max_eq] using hs
    have hround : secs.val * 1000000000 + nanos.val = q := by scalar_tac
    have hresult : core.time.Duration.new (UScalar.cast .U64 secs) subsec ⦃ r => r.toNanos = q ⦄ := by
      unfold core.time.Duration.new
      rw [dite_eq_left hsubsec_lt, WP.spec_ok]
      simpa [core.time.Duration.toNanos, hcast_val, hsubsec] using hround
    apply WP.spec_mono hresult
    intro r hr
    simp [hr, hd, ht]
    refine ⟨fun _ => hb, ?_⟩
    intro h
    unfold maxNanos at h
    scalar_tac
  · rw [ite_eq_right hs, bind_ok]
    have hsecs_gt : 2 ^ 64 - 1 < secs.val := by simpa [U64.max_eq] using Nat.lt_of_not_ge hs
    have hresult : core.time.Duration.MAX ⦃ r => r.toNanos = maxNanos ⦄ := by
      simp [core.time.Duration.MAX, WP.spec_ok, core.time.Duration.toNanos, maxNanos]
    apply WP.spec_mono hresult
    intro r hr
    simp [hr, hd, ht]
    intro h
    unfold maxNanos at h
    scalar_tac

end RoundUp.Proofs
