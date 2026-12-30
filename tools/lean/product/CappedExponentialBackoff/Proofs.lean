-- SPDX-License-Identifier: Apache-2.0
import RestartHistory.Funs
import CappedExponentialBackoff.Spec

/-!
Full-domain proofs about
`crates/actor/domain/src/pattern/capped_exponential_backoff_nanos.rs` against
`CappedExponentialBackoff.Spec.specBaseDelay`, grounded in Apache Pekko v2.0.0
`RetrySupport.scala:404-415` and `Supervision.scala:189-200`.

Every theorem covers the full input domain `(Std.U32, Std.U128, Std.U128)` —
including zero, inverted bounds (`min_nanos > max_nanos`), values above
`u64::MAX`, `restart_count >= 128`, and `u128::MAX` overflow saturation.
-/

namespace CappedExponentialBackoff.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain CappedExponentialBackoff.Spec
open pattern.capped_exponential_backoff_nanos

private theorem shl_one_u128_eq (k : Std.U32) (hk : k.val < 128) :
    ∃ s : Std.U128, (1#u128 <<< k) = ok s ∧ s.val = 2 ^ k.val := by
  have hk' : k.val < UScalarTy.U128.numBits := hk
  have hlt : 2 ^ k.val < 2 ^ UScalarTy.U128.numBits := Nat.pow_lt_pow_right (by decide) hk'
  refine ⟨⟨(1#u128).bv.shiftLeft k.val⟩, ?_, ?_⟩
  · simp only [HShiftLeft.hShiftLeft, UScalar.shiftLeft_UScalar, UScalar.shiftLeft, hk', reduceIte]
  · simp only [BitVec.shiftLeft_eq, UScalar.val]
    simp only [UScalar.bv_toNat, BitVec.toNat_shiftLeft]
    have h1 : (1#u128).val = 1 := rfl
    rw [h1, Nat.shiftLeft_eq, Nat.one_mul]
    exact Nat.mod_eq_of_lt hlt

/-- Full-domain exactness: `capped_exponential_backoff_nanos` always succeeds
and computes `min(max_nanos, min_nanos * 2^restart_count)` in exact arithmetic. -/
theorem capped_exponential_backoff_nanos_exact
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U128) :
    ∃ out,
      capped_exponential_backoff_nanos restart_count min_nanos max_nanos = ok out ∧
      out.val = specBaseDelay restart_count.val min_nanos.val max_nanos.val := by
  unfold capped_exponential_backoff_nanos specBaseDelay
  by_cases hZero : min_nanos = 0#u128
  · refine ⟨0#u128, ?_, ?_⟩
    · simp [hZero]
    · have hm : min_nanos.val = 0 := by
        simpa using congrArg UScalar.val hZero
      simp [hm]
  · have hMinPos : 0 < min_nanos.val := by
      by_contra hLe
      have hVal : min_nanos.val = 0 := Nat.eq_zero_of_not_pos hLe
      apply hZero
      exact UScalar.eq_of_val_eq (by simpa using hVal)
    by_cases hBig : restart_count >= 128#u32
    · refine ⟨max_nanos, ?_, ?_⟩
      · simp [hZero, hBig]
      · have hCount : 128 ≤ restart_count.val := hBig
        have hPow : 2 ^ 128 ≤ 2 ^ restart_count.val := Nat.pow_le_pow_right (by decide) hCount
        have hProd : 2 ^ 128 ≤ min_nanos.val * 2 ^ restart_count.val :=
          calc 2 ^ 128 = 1 * 2 ^ 128 := by simp
            _ ≤ min_nanos.val * 2 ^ restart_count.val := Nat.mul_le_mul hMinPos hPow
        have hMaxLt : max_nanos.val < 2 ^ 128 := max_nanos.hBounds
        have hLe : max_nanos.val ≤ min_nanos.val * 2 ^ restart_count.val :=
          Nat.le_trans (Nat.le_of_lt hMaxLt) hProd
        exact (Nat.min_eq_left hLe).symm
    · have hk : restart_count.val < 128 := Nat.lt_of_not_ge hBig
      obtain ⟨s, hShift, hSVal⟩ := shl_one_u128_eq restart_count hk
      simp only [hZero, ↓reduceIte, hBig, hShift, bind_ok, lift]
      have hMulSpec := U128.checked_mul_bv_spec min_nanos s
      cases hMul : U128.checked_mul min_nanos s with
      | none =>
        refine ⟨max_nanos, rfl, ?_⟩
        rw [hMul] at hMulSpec
        have hOverflow : U128.max < min_nanos.val * 2 ^ restart_count.val := by
          simpa [hSVal] using hMulSpec
        have hMaxLe : max_nanos.val ≤ U128.max := by scalar_tac
        exact (Nat.min_eq_left (Nat.le_trans hMaxLe (Nat.le_of_lt hOverflow))).symm
      | some scaled =>
        rw [hMul] at hMulSpec
        have hScaledVal : scaled.val = min_nanos.val * 2 ^ restart_count.val := by
          simpa [hSVal] using hMulSpec.2.1
        by_cases hLt : scaled < max_nanos
        · refine ⟨scaled, ?_, ?_⟩
          · simp [hLt]
          · have hLtVal : scaled.val < max_nanos.val := hLt
            rw [hScaledVal] at hLtVal ⊢
            exact (Nat.min_eq_right (Nat.le_of_lt hLtVal)).symm
        · refine ⟨max_nanos, ?_, ?_⟩
          · simp [hLt]
          · have hGeVal : max_nanos.val ≤ scaled.val := Nat.le_of_not_lt hLt
            rw [hScaledVal] at hGeVal
            exact (Nat.min_eq_left hGeVal).symm

/-- The returned delay never exceeds `max_nanos` for any inputs. -/
theorem capped_exponential_backoff_nanos_le_max
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U128) :
    ∃ out,
      capped_exponential_backoff_nanos restart_count min_nanos max_nanos = ok out ∧
      out.val ≤ max_nanos.val := by
  obtain ⟨out, hOk, hVal⟩ := capped_exponential_backoff_nanos_exact restart_count min_nanos max_nanos
  refine ⟨out, hOk, ?_⟩
  rw [hVal, specBaseDelay]
  exact Nat.min_le_left _ _

/-- When `min_nanos <= max_nanos`, the delay lies within `[min_nanos, max_nanos]`. -/
theorem capped_exponential_backoff_nanos_in_bounds
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U128)
    (hLe : min_nanos.val ≤ max_nanos.val) :
    ∃ out,
      capped_exponential_backoff_nanos restart_count min_nanos max_nanos = ok out ∧
      min_nanos.val ≤ out.val ∧
      out.val ≤ max_nanos.val := by
  obtain ⟨out, hOk, hVal⟩ := capped_exponential_backoff_nanos_exact restart_count min_nanos max_nanos
  refine ⟨out, hOk, ?_, ?_⟩
  · rw [hVal, specBaseDelay]
    have hPowPos : 1 ≤ 2 ^ restart_count.val := Nat.one_le_two_pow
    have hMinLe : min_nanos.val ≤ min_nanos.val * 2 ^ restart_count.val :=
      calc min_nanos.val = min_nanos.val * 1 := (Nat.mul_one _).symm
        _ ≤ min_nanos.val * 2 ^ restart_count.val := Nat.mul_le_mul_left _ hPowPos
    exact Nat.le_min.mpr ⟨hLe, hMinLe⟩
  · rw [hVal, specBaseDelay]
    exact Nat.min_le_left _ _

/-- Zero `min_nanos` always yields zero, regardless of `restart_count` or `max_nanos`. -/
theorem capped_exponential_backoff_nanos_zero_min
    (restart_count : Std.U32) (max_nanos : Std.U128) :
    capped_exponential_backoff_nanos restart_count 0#u128 max_nanos = ok 0#u128 := by
  obtain ⟨out, hOk, hVal⟩ := capped_exponential_backoff_nanos_exact restart_count 0#u128 max_nanos
  have hZero : out = 0#u128 := UScalar.eq_of_val_eq (by simpa [specBaseDelay] using hVal)
  simpa [hZero] using hOk

/-- Inverted bounds (`min_nanos >= max_nanos`) clamp to `max_nanos`, matching
Pekko's `maxBackoff.min(minBackoff * math.pow(2, restartCount))`. -/
theorem capped_exponential_backoff_nanos_inverted_clamps_to_max
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U128)
    (hGe : max_nanos.val ≤ min_nanos.val) :
    capped_exponential_backoff_nanos restart_count min_nanos max_nanos = ok max_nanos := by
  obtain ⟨out, hOk, hVal⟩ := capped_exponential_backoff_nanos_exact restart_count min_nanos max_nanos
  have hPowPos : 1 ≤ 2 ^ restart_count.val := Nat.one_le_two_pow
  have hLe : max_nanos.val ≤ min_nanos.val * 2 ^ restart_count.val :=
    calc max_nanos.val ≤ min_nanos.val := hGe
      _ = min_nanos.val * 1 := (Nat.mul_one _).symm
      _ ≤ min_nanos.val * 2 ^ restart_count.val := Nat.mul_le_mul_left _ hPowPos
  have hEq : out = max_nanos :=
    UScalar.eq_of_val_eq (by rw [hVal, specBaseDelay, Nat.min_eq_left hLe])
  simpa [hEq] using hOk

/-- At `restart_count = 0`, the delay equals `min(max_nanos, min_nanos)`. -/
theorem capped_exponential_backoff_nanos_zero_count
    (min_nanos max_nanos : Std.U128) :
    ∃ out,
      capped_exponential_backoff_nanos 0#u32 min_nanos max_nanos = ok out ∧
      out.val = min max_nanos.val min_nanos.val := by
  obtain ⟨out, hOk, hVal⟩ := capped_exponential_backoff_nanos_exact 0#u32 min_nanos max_nanos
  exact ⟨out, hOk, by simpa [specBaseDelay] using hVal⟩

/-- Any positive `min_nanos` with `restart_count >= 128` saturates at `max_nanos`. -/
theorem capped_exponential_backoff_nanos_overflow_saturates
    (restart_count : Std.U32) (min_nanos max_nanos : Std.U128)
    (hPos : 0 < min_nanos.val) (hBig : 128 ≤ restart_count.val) :
    capped_exponential_backoff_nanos restart_count min_nanos max_nanos = ok max_nanos := by
  obtain ⟨out, hOk, hVal⟩ := capped_exponential_backoff_nanos_exact restart_count min_nanos max_nanos
  have hPow : 2 ^ 128 ≤ 2 ^ restart_count.val := Nat.pow_le_pow_right (by decide) hBig
  have hProd : 2 ^ 128 ≤ min_nanos.val * 2 ^ restart_count.val :=
    calc 2 ^ 128 = 1 * 2 ^ 128 := by simp
      _ ≤ min_nanos.val * 2 ^ restart_count.val := Nat.mul_le_mul hPos hPow
  have hLe : max_nanos.val ≤ min_nanos.val * 2 ^ restart_count.val :=
    Nat.le_trans (Nat.le_of_lt max_nanos.hBounds) hProd
  have hEq : out = max_nanos :=
    UScalar.eq_of_val_eq (by rw [hVal, specBaseDelay, Nat.min_eq_left hLe])
  simpa [hEq] using hOk

/-- The base delay is monotonically non-decreasing in `restart_count`. -/
theorem capped_exponential_backoff_nanos_monotone_count
    (r1 r2 : Std.U32) (min_nanos max_nanos : Std.U128) (hLe : r1.val ≤ r2.val) :
    ∃ out1 out2,
      capped_exponential_backoff_nanos r1 min_nanos max_nanos = ok out1 ∧
      capped_exponential_backoff_nanos r2 min_nanos max_nanos = ok out2 ∧
      out1.val ≤ out2.val := by
  obtain ⟨out1, hOk1, hVal1⟩ := capped_exponential_backoff_nanos_exact r1 min_nanos max_nanos
  obtain ⟨out2, hOk2, hVal2⟩ := capped_exponential_backoff_nanos_exact r2 min_nanos max_nanos
  refine ⟨out1, out2, hOk1, hOk2, ?_⟩
  rw [hVal1, hVal2, specBaseDelay, specBaseDelay]
  have hPow : 2 ^ r1.val ≤ 2 ^ r2.val := Nat.pow_le_pow_right (by decide) hLe
  exact Nat.le_min.mpr
    ⟨Nat.min_le_left _ _, Nat.le_trans (Nat.min_le_right _ _) (Nat.mul_le_mul_left min_nanos.val hPow)⟩

/-! ## Negative controls -/

/-- Refutes the legacy `u64` truncation mutant above `2^64 - 1` nanoseconds. -/
theorem refutes_mutant_u64_truncated :
    ¬∀ r m M, mutantU64Truncated r m M = specBaseDelay r m M := by
  intro h
  have := h 0 (2 ^ 64) (2 ^ 64)
  simp [mutantU64Truncated, specBaseDelay] at this

/-- Refutes a mutant that returns `min_nanos` when `min_nanos > max_nanos`. -/
theorem refutes_mutant_inverted_returns_min :
    ¬∀ r m M, mutantInvertedReturnsMin r m M = specBaseDelay r m M := by
  intro h
  have := h 0 2 1
  simp [mutantInvertedReturnsMin, specBaseDelay] at this

end CappedExponentialBackoff.Proofs
