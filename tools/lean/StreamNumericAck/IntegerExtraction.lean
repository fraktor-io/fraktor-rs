import HeavyQueueGuard
import StreamNumericAck.Generated
import StreamNumericAck.Rounding
import StreamNumericAck.IntegerRounding
import StreamNumericAck.Widen

namespace StreamNumericAck.IntegerExtraction

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.actor_interop.numeric_ack
open StreamNumericAck.Specification StreamNumericAck.IntegerRounding

theorem magnitudeFacts (n : I64) (nonzero : n.val ≠ 0) :
    0 < n.val.natAbs ∧ n.val.natAbs ≤ 2 ^ 63 := by
  have bounds := n.hBounds
  have half : (2 : Int) ^ (IScalarTy.I64.numBits - 1) = 9223372036854775808 := by rfl
  rw [half] at bounds
  constructor <;> agrind

theorem extractedBinary32Bits (n : I64) :
    integer_bits n 23#u32 8#u32 127#u64 ⦃ out => out.val = integerBitsNat binary32 n.val ⦄ := by
  have size : U64.size = 18446744073709551616 := by simp [U64.size, U64.numBits]
  have unit : (2 : Nat) ^ 23 = 8388608 := rfl
  have signUnit : (2 : Nat) ^ 31 = 2147483648 := rfl
  have spread : (2 : Nat) ^ (23 + 1) = 16777216 := rfl
  unfold integer_bits
  simp only [lift, bind_ok]
  split
  · rename_i zero
    subst zero
    simp [integerBitsNat]
  · rename_i nonzero
    have nz : n.val ≠ 0 := fun h => nonzero (IScalar.eq_of_val_eq (by rw [h]; rfl))
    obtain ⟨positive, range⟩ := magnitudeFacts n nz
    have exponentFits := magnitudeExponent n.val nz range
    obtain ⟨carryFits, fractionFits, -, -⟩ := encodedFields 23 n.val.natAbs positive
    obtain ⟨sigLow, sigHigh, sigExact⟩ := significandRange 23 n.val.natAbs positive
    step as ⟨i1, hi1⟩
    step as ⟨sign, hsign⟩
    have signValue : sign.val = (if n.val < 0 then 1 else 0) * 2147483648 := by
      rw [hsign, hi1, size]
      by_cases neg : n.val < 0
      · have below : n < 0#i64 := (IScalar.lt_equiv n 0#i64).2 (by simpa using neg)
        simp [core.convert.num.FromU64Bool.from, below, neg]
      · have notBelow : ¬ n < 0#i64 := fun h => neg (by simpa using (IScalar.lt_equiv n 0#i64).1 h)
        simp [core.convert.num.FromU64Bool.from, notBelow, neg]
    simp only [← apply_ite ok, bind_ok]
    have magnitudeValue := StreamNumericAck.IntegerParts.signedMagnitude n
    generalize (if n < 0#i64 then core.num.U64.wrapping_sub 0#u64 (IScalar.hcast .U64 n)
      else IScalar.hcast .U64 n) = M at magnitudeValue ⊢
    have zeros := StreamNumericAck.IntegerParts.floorExponent M (by rw [magnitudeValue]; agrind)
    rw [magnitudeValue] at zeros
    step as ⟨exponent, hexp⟩
    have exponentValue : exponent.val = Nat.log 2 n.val.natAbs := by rw [hexp, zeros]; agrind
    have bits : integerBitsNat binary32 n.val =
        (if n.val < 0 then 1 else 0) * 2147483648 +
          (Nat.log 2 n.val.natAbs + 127 + roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1)) * 8388608 +
          roundedSignificand 23 n.val.natAbs % 2 ^ 23 := by
      unfold integerBitsNat
      rw [ite_eq_right nz]
      split <;> rfl
    rw [bits]
    split
    · rename_i small
      have exact : Nat.log 2 n.val.natAbs ≤ 23 := by
        have := (UScalar.le_equiv exponent 23#u32).1 small
        rw [exponentValue] at this
        exact this
      have exactValue : roundedSignificand 23 n.val.natAbs =
          n.val.natAbs * 2 ^ (23 - Nat.log 2 n.val.natAbs) := by
        unfold roundedSignificand
        rw [ite_eq_left exact]
      step as ⟨shift, hshift⟩
      step as ⟨significand, hsig⟩
      have sigValue : significand.val = roundedSignificand 23 n.val.natAbs := by
        have fits := sigExact exact
        rw [hsig, hshift, magnitudeValue, exponentValue, Nat.shiftLeft_eq, size, ← exactValue]
        exact Nat.mod_eq_of_lt (by agrind)
      step as ⟨biased, hbiased⟩
      step as ⟨i5, hi5⟩
      step as ⟨carry, hcarry⟩
      step as ⟨exponent1, hexponent1⟩
      step as ⟨i7, hi7⟩
      step as ⟨i9, hi9⟩
      step as ⟨i10, hi10⟩
      have carryValue : carry.val = roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1) := by
        rw [hcarry, hi5, sigValue, Nat.shiftRight_eq_div_pow]
      have exponent1Value : exponent1.val =
          Nat.log 2 n.val.natAbs + 127 + roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1) := by
        rw [hexponent1, hbiased, carryValue, core.convert.num.FromU64U32.from_val_eq, exponentValue]
      have fieldValue : i7.val =
          (Nat.log 2 n.val.natAbs + 127 + roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1)) * 8388608 := by
        simp only [hi7, exponent1Value, Nat.shiftLeft_eq, size, ← unit]
        exact Nat.mod_eq_of_lt (by rw [unit]; agrind)
      have maskValue : i10.val = 8388607 := by
        simp only [hi10, hi9, size]
        rfl
      simp only [WP.spec_ok, UScalar.val_or, UScalar.val_and, signValue, fieldValue, maskValue, sigValue]
      have masked : roundedSignificand 23 n.val.natAbs &&& 8388607 = roundedSignificand 23 n.val.natAbs % 8388608 :=
        Nat.and_two_pow_sub_one_eq_mod _ 23
      rw [masked, unit]
      have signFits : (if n.val < 0 then 1 else 0) ≤ 1 := by split <;> agrind
      generalize (if n.val < 0 then 1 else 0) = s at signFits ⊢
      generalize roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1) = carried at carryFits ⊢
      generalize Nat.log 2 n.val.natAbs = e at exponentFits ⊢
      rw [Widen.orAdd (high := s * 2147483648) (low := (e + 127 + carried) * 8388608) (k := 31)
          (by rw [signUnit]; agrind) (by rw [signUnit]; agrind),
        Widen.orAdd (high := s * 2147483648 + (e + 127 + carried) * 8388608)
          (low := roundedSignificand 23 n.val.natAbs % 8388608) (k := 23)
          (by rw [unit]; exact Nat.mod_lt _ (by decide)) (by rw [unit]; agrind)]
    · rename_i large
      have notExact : ¬ Nat.log 2 n.val.natAbs ≤ 23 := by
        intro h
        apply large
        apply (UScalar.le_equiv exponent 23#u32).2
        rw [exponentValue]
        exact h
      step as ⟨shift, hshift⟩
      step as ⟨spacing, hspacing⟩
      have spacingValue : spacing.val = 2 ^ (Nat.log 2 n.val.natAbs - 23) := by
        rw [hspacing, hshift, exponentValue, Nat.shiftLeft_eq, Nat.one_mul, size]
        have small : 2 ^ (Nat.log 2 n.val.natAbs - 23) < 2 ^ 64 :=
          Nat.pow_lt_pow_right (by decide) (by agrind)
        exact Nat.mod_eq_of_lt (lt_of_lt_of_eq small rfl)
      have spacingPositive : 0 < spacing.val := by rw [spacingValue]; exact Nat.two_pow_pos _
      have magnitudeBound : M.val ≤ 2 ^ 63 := by rw [magnitudeValue]; exact range
      step with RoundCorrespondence.rustRoundValue M spacing spacingPositive magnitudeBound as ⟨significand, hsig⟩
      have sigValue : significand.val = roundedSignificand 23 n.val.natAbs := by
        rw [hsig, magnitudeValue, spacingValue]
        unfold roundedSignificand
        rw [ite_eq_right notExact]
      step as ⟨biased, hbiased⟩
      step as ⟨i5, hi5⟩
      step as ⟨carry, hcarry⟩
      step as ⟨exponent1, hexponent1⟩
      step as ⟨i7, hi7⟩
      step as ⟨i9, hi9⟩
      step as ⟨i10, hi10⟩
      have carryValue : carry.val = roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1) := by
        rw [hcarry, hi5, sigValue, Nat.shiftRight_eq_div_pow]
      have exponent1Value : exponent1.val =
          Nat.log 2 n.val.natAbs + 127 + roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1) := by
        rw [hexponent1, hbiased, carryValue, core.convert.num.FromU64U32.from_val_eq, exponentValue]
      have fieldValue : i7.val =
          (Nat.log 2 n.val.natAbs + 127 + roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1)) * 8388608 := by
        simp only [hi7, exponent1Value, Nat.shiftLeft_eq, size, ← unit]
        exact Nat.mod_eq_of_lt (by rw [unit]; agrind)
      have maskValue : i10.val = 8388607 := by
        simp only [hi10, hi9, size]
        rfl
      simp only [WP.spec_ok, UScalar.val_or, UScalar.val_and, signValue, fieldValue, maskValue, sigValue]
      have masked : roundedSignificand 23 n.val.natAbs &&& 8388607 = roundedSignificand 23 n.val.natAbs % 8388608 :=
        Nat.and_two_pow_sub_one_eq_mod _ 23
      rw [masked, unit]
      have signFits : (if n.val < 0 then 1 else 0) ≤ 1 := by split <;> agrind
      generalize (if n.val < 0 then 1 else 0) = s at signFits ⊢
      generalize roundedSignificand 23 n.val.natAbs / 2 ^ (23 + 1) = carried at carryFits ⊢
      generalize Nat.log 2 n.val.natAbs = e at exponentFits ⊢
      rw [Widen.orAdd (high := s * 2147483648) (low := (e + 127 + carried) * 8388608) (k := 31)
          (by rw [signUnit]; agrind) (by rw [signUnit]; agrind),
        Widen.orAdd (high := s * 2147483648 + (e + 127 + carried) * 8388608)
          (low := roundedSignificand 23 n.val.natAbs % 8388608) (k := 23)
          (by rw [unit]; exact Nat.mod_lt _ (by decide)) (by rw [unit]; agrind)]

theorem extractedBinary64Bits (n : I64) :
    integer_bits n 52#u32 11#u32 1023#u64 ⦃ out => out.val = integerBitsNat binary64 n.val ⦄ := by
  have size : U64.size = 18446744073709551616 := by simp [U64.size, U64.numBits]
  have unit : (2 : Nat) ^ 52 = 4503599627370496 := rfl
  have signUnit : (2 : Nat) ^ 63 = 9223372036854775808 := rfl
  have spread : (2 : Nat) ^ (52 + 1) = 9007199254740992 := rfl
  unfold integer_bits
  simp only [lift, bind_ok]
  split
  · rename_i zero
    subst zero
    simp [integerBitsNat]
  · rename_i nonzero
    have nz : n.val ≠ 0 := fun h => nonzero (IScalar.eq_of_val_eq (by rw [h]; rfl))
    obtain ⟨positive, range⟩ := magnitudeFacts n nz
    have exponentFits := magnitudeExponent n.val nz range
    obtain ⟨carryFits, fractionFits, -, -⟩ := encodedFields 52 n.val.natAbs positive
    obtain ⟨sigLow, sigHigh, sigExact⟩ := significandRange 52 n.val.natAbs positive
    step as ⟨i1, hi1⟩
    step as ⟨sign, hsign⟩
    have signValue : sign.val = (if n.val < 0 then 1 else 0) * 9223372036854775808 := by
      rw [hsign, hi1, size]
      by_cases neg : n.val < 0
      · have below : n < 0#i64 := (IScalar.lt_equiv n 0#i64).2 (by simpa using neg)
        simp [core.convert.num.FromU64Bool.from, below, neg]
      · have notBelow : ¬ n < 0#i64 := fun h => neg (by simpa using (IScalar.lt_equiv n 0#i64).1 h)
        simp [core.convert.num.FromU64Bool.from, notBelow, neg]
    simp only [← apply_ite ok, bind_ok]
    have magnitudeValue := StreamNumericAck.IntegerParts.signedMagnitude n
    generalize (if n < 0#i64 then core.num.U64.wrapping_sub 0#u64 (IScalar.hcast .U64 n)
      else IScalar.hcast .U64 n) = M at magnitudeValue ⊢
    have zeros := StreamNumericAck.IntegerParts.floorExponent M (by rw [magnitudeValue]; agrind)
    rw [magnitudeValue] at zeros
    step as ⟨exponent, hexp⟩
    have exponentValue : exponent.val = Nat.log 2 n.val.natAbs := by rw [hexp, zeros]; agrind
    have bits : integerBitsNat binary64 n.val =
        (if n.val < 0 then 1 else 0) * 9223372036854775808 +
          (Nat.log 2 n.val.natAbs + 1023 + roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1)) * 4503599627370496 +
          roundedSignificand 52 n.val.natAbs % 2 ^ 52 := by
      unfold integerBitsNat
      rw [ite_eq_right nz]
      split <;> rfl
    rw [bits]
    split
    · rename_i small
      have exact : Nat.log 2 n.val.natAbs ≤ 52 := by
        have := (UScalar.le_equiv exponent 52#u32).1 small
        rw [exponentValue] at this
        exact this
      have exactValue : roundedSignificand 52 n.val.natAbs =
          n.val.natAbs * 2 ^ (52 - Nat.log 2 n.val.natAbs) := by
        unfold roundedSignificand
        rw [ite_eq_left exact]
      step as ⟨shift, hshift⟩
      step as ⟨significand, hsig⟩
      have sigValue : significand.val = roundedSignificand 52 n.val.natAbs := by
        have fits := sigExact exact
        rw [hsig, hshift, magnitudeValue, exponentValue, Nat.shiftLeft_eq, size, ← exactValue]
        exact Nat.mod_eq_of_lt (by agrind)
      step as ⟨biased, hbiased⟩
      step as ⟨i5, hi5⟩
      step as ⟨carry, hcarry⟩
      step as ⟨exponent1, hexponent1⟩
      step as ⟨i7, hi7⟩
      step as ⟨i9, hi9⟩
      step as ⟨i10, hi10⟩
      have carryValue : carry.val = roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1) := by
        rw [hcarry, hi5, sigValue, Nat.shiftRight_eq_div_pow]
      have exponent1Value : exponent1.val =
          Nat.log 2 n.val.natAbs + 1023 + roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1) := by
        rw [hexponent1, hbiased, carryValue, core.convert.num.FromU64U32.from_val_eq, exponentValue]
      have fieldValue : i7.val =
          (Nat.log 2 n.val.natAbs + 1023 + roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1)) * 4503599627370496 := by
        simp only [hi7, exponent1Value, Nat.shiftLeft_eq, size, ← unit]
        exact Nat.mod_eq_of_lt (by rw [unit]; agrind)
      have maskValue : i10.val = 4503599627370495 := by
        simp only [hi10, hi9, size]
        rfl
      simp only [WP.spec_ok, UScalar.val_or, UScalar.val_and, signValue, fieldValue, maskValue, sigValue]
      have masked : roundedSignificand 52 n.val.natAbs &&& 4503599627370495 = roundedSignificand 52 n.val.natAbs % 4503599627370496 :=
        Nat.and_two_pow_sub_one_eq_mod _ 52
      rw [masked, unit]
      have signFits : (if n.val < 0 then 1 else 0) ≤ 1 := by split <;> agrind
      generalize (if n.val < 0 then 1 else 0) = s at signFits ⊢
      generalize roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1) = carried at carryFits ⊢
      generalize Nat.log 2 n.val.natAbs = e at exponentFits ⊢
      rw [Widen.orAdd (high := s * 9223372036854775808) (low := (e + 1023 + carried) * 4503599627370496) (k := 63)
          (by rw [signUnit]; agrind) (by rw [signUnit]; agrind),
        Widen.orAdd (high := s * 9223372036854775808 + (e + 1023 + carried) * 4503599627370496)
          (low := roundedSignificand 52 n.val.natAbs % 4503599627370496) (k := 52)
          (by rw [unit]; exact Nat.mod_lt _ (by decide)) (by rw [unit]; agrind)]
    · rename_i large
      have notExact : ¬ Nat.log 2 n.val.natAbs ≤ 52 := by
        intro h
        apply large
        apply (UScalar.le_equiv exponent 52#u32).2
        rw [exponentValue]
        exact h
      step as ⟨shift, hshift⟩
      step as ⟨spacing, hspacing⟩
      have spacingValue : spacing.val = 2 ^ (Nat.log 2 n.val.natAbs - 52) := by
        rw [hspacing, hshift, exponentValue, Nat.shiftLeft_eq, Nat.one_mul, size]
        have small : 2 ^ (Nat.log 2 n.val.natAbs - 52) < 2 ^ 64 :=
          Nat.pow_lt_pow_right (by decide) (by agrind)
        exact Nat.mod_eq_of_lt (lt_of_lt_of_eq small rfl)
      have spacingPositive : 0 < spacing.val := by rw [spacingValue]; exact Nat.two_pow_pos _
      have magnitudeBound : M.val ≤ 2 ^ 63 := by rw [magnitudeValue]; exact range
      step with RoundCorrespondence.rustRoundValue M spacing spacingPositive magnitudeBound as ⟨significand, hsig⟩
      have sigValue : significand.val = roundedSignificand 52 n.val.natAbs := by
        rw [hsig, magnitudeValue, spacingValue]
        unfold roundedSignificand
        rw [ite_eq_right notExact]
      step as ⟨biased, hbiased⟩
      step as ⟨i5, hi5⟩
      step as ⟨carry, hcarry⟩
      step as ⟨exponent1, hexponent1⟩
      step as ⟨i7, hi7⟩
      step as ⟨i9, hi9⟩
      step as ⟨i10, hi10⟩
      have carryValue : carry.val = roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1) := by
        rw [hcarry, hi5, sigValue, Nat.shiftRight_eq_div_pow]
      have exponent1Value : exponent1.val =
          Nat.log 2 n.val.natAbs + 1023 + roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1) := by
        rw [hexponent1, hbiased, carryValue, core.convert.num.FromU64U32.from_val_eq, exponentValue]
      have fieldValue : i7.val =
          (Nat.log 2 n.val.natAbs + 1023 + roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1)) * 4503599627370496 := by
        simp only [hi7, exponent1Value, Nat.shiftLeft_eq, size, ← unit]
        exact Nat.mod_eq_of_lt (by rw [unit]; agrind)
      have maskValue : i10.val = 4503599627370495 := by
        simp only [hi10, hi9, size]
        rfl
      simp only [WP.spec_ok, UScalar.val_or, UScalar.val_and, signValue, fieldValue, maskValue, sigValue]
      have masked : roundedSignificand 52 n.val.natAbs &&& 4503599627370495 = roundedSignificand 52 n.val.natAbs % 4503599627370496 :=
        Nat.and_two_pow_sub_one_eq_mod _ 52
      rw [masked, unit]
      have signFits : (if n.val < 0 then 1 else 0) ≤ 1 := by split <;> agrind
      generalize (if n.val < 0 then 1 else 0) = s at signFits ⊢
      generalize roundedSignificand 52 n.val.natAbs / 2 ^ (52 + 1) = carried at carryFits ⊢
      generalize Nat.log 2 n.val.natAbs = e at exponentFits ⊢
      rw [Widen.orAdd (high := s * 9223372036854775808) (low := (e + 1023 + carried) * 4503599627370496) (k := 63)
          (by rw [signUnit]; agrind) (by rw [signUnit]; agrind),
        Widen.orAdd (high := s * 9223372036854775808 + (e + 1023 + carried) * 4503599627370496)
          (low := roundedSignificand 52 n.val.natAbs % 4503599627370496) (k := 52)
          (by rw [unit]; exact Nat.mod_lt _ (by decide)) (by rw [unit]; agrind)]

end StreamNumericAck.IntegerExtraction
