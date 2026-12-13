import HeavyQueueGuard
import Mathlib.Data.Nat.Log
import StreamNumericAck.Generated
import StreamNumericAck.Specification
import StreamNumericAck.Layout
import StreamNumericAck.Rounding

namespace StreamNumericAck.Widen

open StreamNumericAck.Specification

/-- The binary64 encoding `widen` builds from binary32 bits, as arithmetic on the fields. -/
def widenNat (n : Nat) : Nat :=
  let s := n / 2 ^ 31
  let e := n / 2 ^ 23 % 256
  let f := n % 2 ^ 23
  if e = 255 then s * 2 ^ 63 + 2047 * 2 ^ 52 + f * 2 ^ 29
  else if e = 0 then
    if f = 0 then s * 2 ^ 63
    else s * 2 ^ 63 + (874 + Nat.log 2 f) * 2 ^ 52 + (f * 2 ^ (52 - Nat.log 2 f) - 2 ^ 52)
  else s * 2 ^ 63 + (e + 896) * 2 ^ 52 + f * 2 ^ 29

/-- The leading bit of a binary32 subnormal fraction and the binary64 significand it moves to. -/
theorem subnormalScale (f : Nat) (nonzero : f ≠ 0) (small : f < 8388608) :
    Nat.log 2 f ≤ 22 ∧ 4503599627370496 ≤ f * 2 ^ (52 - Nat.log 2 f) ∧
      f * 2 ^ (52 - Nat.log 2 f) < 9007199254740992 ∧ 2 ^ Nat.log 2 f ≤ f := by
  have leading : 2 ^ Nat.log 2 f ≤ f := Nat.pow_log_le_self 2 nonzero
  have below : f < 2 ^ (Nat.log 2 f + 1) := Nat.lt_pow_succ_log_self (by decide) f
  generalize Nat.log 2 f = top at leading below ⊢
  have topFits : top ≤ 22 := by
    by_contra large
    have : 2 ^ 23 ≤ 2 ^ top := Nat.pow_le_pow_right (by decide) (by agrind)
    agrind
  have scale : 2 ^ (top + 1) * 2 ^ (52 - top) = 9007199254740992 := by
    rw [← Nat.pow_add, show top + 1 + (52 - top) = 53 by agrind]
  have low : 2 ^ top * 2 ^ (52 - top) = 4503599627370496 := by
    rw [← Nat.pow_add, show top + (52 - top) = 52 by agrind]
  refine ⟨topFits, ?_, ?_, leading⟩
  · rw [← low]; exact Nat.mul_le_mul_right _ leading
  · rw [← scale]; exact Nat.mul_lt_mul_of_pos_right below (Nat.two_pow_pos _)

theorem widenNatPreserves (n : Nat) (valid : n < 2 ^ 32) :
    preservesWidening (decode binary32 n) (decode binary64 (widenNat n)) := by
  have p63 : (2 : Nat) ^ 63 = 9223372036854775808 := by decide
  have p52 : (2 : Nat) ^ 52 = 4503599627370496 := by decide
  have p31 : (2 : Nat) ^ 31 = 2147483648 := by decide
  have p29 : (2 : Nat) ^ 29 = 536870912 := by decide
  have p23 : (2 : Nat) ^ 23 = 8388608 := by decide
  have p32 : (2 : Nat) ^ 32 = 4294967296 := by decide
  rw [p32] at valid
  unfold widenNat
  simp only
  have split32 : n = n / 2 ^ 31 * 2147483648 + n / 2 ^ 23 % 256 * 8388608 + n % 2 ^ 23 := by
    rw [p31, p23]; agrind
  have sFits : n / 2 ^ 31 < 2 := by rw [p31]; agrind
  have eFits : n / 2 ^ 23 % 256 < 256 := Nat.mod_lt _ (by decide)
  have fFits : n % 2 ^ 23 < 8388608 := by rw [p23]; agrind
  generalize n / 2 ^ 31 = s at split32 sFits ⊢
  generalize n / 2 ^ 23 % 256 = e at split32 eFits ⊢
  generalize n % 2 ^ 23 = f at split32 fFits ⊢
  subst split32
  rw [Layout.decodeBinary32Fields s e f eFits fFits]
  by_cases special : e = 255
  · have bits : s * 2 ^ 63 + 2047 * 2 ^ 52 + f * 2 ^ 29 =
        s * 9223372036854775808 + 2047 * 4503599627370496 + f * 536870912 := by
      rw [p63, p52, p29]
    rw [ite_eq_left special, ite_eq_left special, bits,
      Layout.decodeBinary64Fields s 2047 (f * 536870912) (by decide)
        (by simpa using Nat.mul_lt_mul_of_pos_right fFits (show 0 < 536870912 by decide)), ite_eq_left rfl]
    by_cases zero : f = 0
    · subst zero
      simp [preservesWidening, sameValue]
    · have shifted : f * 536870912 ≠ 0 := by agrind
      rw [ite_eq_right zero, ite_eq_right shifted]
      trivial
  · rw [ite_eq_right special, ite_eq_right special]
    by_cases subnormal : e = 0
    · rw [ite_eq_left subnormal, ite_eq_left subnormal]
      by_cases zero : f = 0
      · rw [ite_eq_left zero]
        subst zero
        have bits : s * 2 ^ 63 = s * 9223372036854775808 + 0 * 4503599627370496 + 0 := by
          rw [p63]; agrind
        rw [bits, Layout.decodeBinary64Fields s 0 0 (by decide) (by decide)]
        rw [ite_eq_right (by decide), ite_eq_left rfl]
        exact ⟨rfl, by simp only [units, Nat.zero_mul]⟩
      · rw [ite_eq_right zero]
        obtain ⟨topFits, lower, upper, leading⟩ := subnormalScale f zero fFits
        generalize Nat.log 2 f = top at topFits lower upper leading ⊢
        have bits : s * 2 ^ 63 + (874 + top) * 2 ^ 52 + (f * 2 ^ (52 - top) - 2 ^ 52) =
            s * 9223372036854775808 + (874 + top) * 4503599627370496 + (f * 2 ^ (52 - top) - 2 ^ 52) := by
          rw [p63, p52]
        rw [bits, Layout.decodeBinary64Fields s (874 + top) (f * 2 ^ (52 - top) - 2 ^ 52)
            (by agrind) (by rw [p52]; agrind),
          ite_eq_right (by agrind : ¬ 874 + top = 2047), ite_eq_right (by agrind : ¬ 874 + top = 0)]
        have coefficient : (4503599627370496 : Nat) + (f * 2 ^ (52 - top) - 2 ^ 52) =
            2 ^ 52 + (f * 2 ^ (52 - top) - 2 ^ 52) := by rw [p52]
        have power : ((874 + top : Nat) : Int) - 1075 = (top : Int) - 201 := by agrind
        rw [coefficient, power]
        exact widenSubnormalFields (decide (s = 1)) f top topFits leading
    · rw [ite_eq_right subnormal, ite_eq_right subnormal]
      have bits : s * 2 ^ 63 + (e + 896) * 2 ^ 52 + f * 2 ^ 29 =
          s * 9223372036854775808 + (e + 896) * 4503599627370496 + f * 536870912 := by
        rw [p63, p52, p29]
      rw [bits, Layout.decodeBinary64Fields s (e + 896) (f * 536870912) (by agrind)
        (by simpa using Nat.mul_lt_mul_of_pos_right fFits (show 0 < 536870912 by decide)),
        ite_eq_right (by agrind : ¬ e + 896 = 2047), ite_eq_right (by agrind : ¬ e + 896 = 0)]
      have source : (8388608 : Nat) + f = 2 ^ 23 + f := by rw [p23]
      have coefficient : (4503599627370496 : Nat) + f * 536870912 = 2 ^ 52 + f * 2 ^ 29 := by
        rw [p52, p29]
      have power : ((e + 896 : Nat) : Int) - 1075 = (e : Int) - 179 := by agrind
      rw [source, coefficient, power]
      exact widenNormalFields (decide (s = 1)) f e

theorem orAdd {high low k : Nat} (lowFits : low < 2 ^ k) (aligned : high % 2 ^ k = 0) :
    high ||| low = high + low := by
  obtain ⟨a, rfl⟩ : 2 ^ k ∣ high := Nat.dvd_of_mod_eq_zero aligned
  exact (Nat.two_pow_add_eq_or_of_lt lowFits a).symm

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.actor_interop.numeric_ack

theorem extractedWidenValue (x : U32) : widen x ⦃ out => out.val = widenNat x.val ⦄ := by
  have bounded : x.val < 4294967296 := by scalar_tac
  have m8 : ∀ y : Nat, y &&& 255 = y % 256 := fun y => Nat.and_two_pow_sub_one_eq_mod y 8
  have m23 : ∀ y : Nat, y &&& 8388607 = y % 8388608 := fun y => Nat.and_two_pow_sub_one_eq_mod y 23
  have m52 : ∀ y : Nat, y &&& 4503599627370495 = y % 4503599627370496 :=
    fun y => Nat.and_two_pow_sub_one_eq_mod y 52
  have l255 : (255#u32 : U32).val = 255 := rfl
  have l0 : (0#u32 : U32).val = 0 := rfl
  have l0w : (0#u64 : U64).val = 0 := rfl
  have l23 : (8388607#u32 : U32).val = 8388607 := rfl
  have l52 : (4503599627370495#u64 : U64).val = 4503599627370495 := rfl
  have l2047 : (9218868437227405312#u64 : U64).val = 9218868437227405312 := rfl
  have size : U64.size = 18446744073709551616 := by simp [U64.size, U64.numBits]
  have p63 : (2 : Nat) ^ 63 = 9223372036854775808 := rfl
  have p52 : (2 : Nat) ^ 52 = 4503599627370496 := rfl
  have p29 : (2 : Nat) ^ 29 = 536870912 := rfl
  have fraction : (core.convert.num.FromU64U32.from (x &&& 8388607#u32)).val = x.val % 8388608 := by
    rw [core.convert.num.FromU64U32.from_val_eq, UScalar.val_and, l23, m23]
  unfold widen
  simp only [lift, bind_ok]
  step as ⟨i, hi, _⟩
  step as ⟨sign, hsign, _⟩
  step as ⟨i2, hi2, _⟩
  have signValue : sign.val = x.val / 2147483648 * 9223372036854775808 := by
    rw [hsign, core.convert.num.FromU64U32.from_val_eq, hi, Nat.shiftRight_eq_div_pow,
      Nat.shiftLeft_eq, size]
    have : x.val / 2 ^ 31 < 2 := by
      have : x.val / 2 ^ 31 = x.val / 2147483648 := rfl
      agrind
    rw [Nat.mod_eq_of_lt (by agrind), p63]
  have exponentValue : (i2 &&& 255#u32).val = x.val / 8388608 % 256 := by
    rw [UScalar.val_and, l255, m8, hi2, Nat.shiftRight_eq_div_pow]
  unfold widenNat
  simp only
  have s31 : x.val / 2 ^ 31 = x.val / 2147483648 := rfl
  have s23 : x.val / 2 ^ 23 % 256 = x.val / 8388608 % 256 := rfl
  have f23 : x.val % 2 ^ 23 = x.val % 8388608 := rfl
  rw [s31, s23, f23]
  have sFits : x.val / 2147483648 < 2 := by agrind
  split
  · rename_i special
    have e255 : x.val / 8388608 % 256 = 255 := by
      rw [← exponentValue, special, l255]
    step as ⟨i5, hi5, _⟩
    have fracValue : i5.val = x.val % 8388608 * 536870912 := by
      rw [hi5, fraction, Nat.shiftLeft_eq, p29, size]
      exact Nat.mod_eq_of_lt (by agrind)
    simp only [UScalar.val_or, signValue, l2047, fracValue, ite_eq_left e255]
    rw [orAdd (high := x.val / 2147483648 * 9223372036854775808) (low := 9218868437227405312) (k := 63)
        (by agrind) (by agrind),
      orAdd (low := x.val % 8388608 * 536870912) (k := 52) (by agrind) (by agrind)]
    simp only [p63, p52, p29]
  · rename_i notSpecial
    have e255 : ¬ x.val / 8388608 % 256 = 255 := by
      intro h; apply notSpecial; apply UScalar.eq_of_val_eq; rw [exponentValue, h, l255]
    rw [ite_eq_right e255]
    split
    · rename_i normal
      have e0 : ¬ x.val / 8388608 % 256 = 0 := by
        intro h; simp only [bne_iff_ne, ne_eq] at normal
        exact normal (UScalar.eq_of_val_eq (by rw [exponentValue, h, l0]))
      rw [ite_eq_right e0]
      step as ⟨i5, hi5⟩
      step as ⟨i6, hi6, _⟩
      step as ⟨i8, hi8, _⟩
      have expField : i6.val = (x.val / 8388608 % 256 + 896) * 4503599627370496 := by
        rw [hi6, hi5, core.convert.num.FromU64U32.from_val_eq, exponentValue, Nat.shiftLeft_eq, p52, size]
        exact Nat.mod_eq_of_lt (by agrind)
      have fracValue : i8.val = x.val % 8388608 * 536870912 := by
        rw [hi8, fraction, Nat.shiftLeft_eq, p29, size]
        exact Nat.mod_eq_of_lt (by agrind)
      simp only [UScalar.val_or, signValue, expField, fracValue]
      rw [orAdd (high := x.val / 2147483648 * 9223372036854775808)
          (low := (x.val / 8388608 % 256 + 896) * 4503599627370496) (k := 63) (by agrind) (by agrind),
        orAdd (low := x.val % 8388608 * 536870912) (k := 52) (by agrind) (by agrind)]
      simp only [p63, p52, p29]
    · rename_i subnormal
      have e0 : x.val / 8388608 % 256 = 0 := by
        simp only [bne_iff_ne, ne_eq, Decidable.not_not] at subnormal
        rw [← exponentValue, subnormal, l0]
      rw [ite_eq_left e0]
      split
      · rename_i zero
        have f0 : x.val % 8388608 = 0 := by rw [← fraction, zero, l0w]
        simp only [WP.spec_ok, signValue, ite_eq_left f0, p63]
      · rename_i nonzero
        have f0 : ¬ x.val % 8388608 = 0 := by
          intro h; exact nonzero (UScalar.eq_of_val_eq (by rw [fraction, h, l0w]))
        rw [ite_eq_right f0]
        obtain ⟨topFits, lower, upper, -⟩ := subnormalScale (x.val % 8388608) f0 (by agrind)
        have zeros := StreamNumericAck.IntegerParts.floorExponent
          (core.convert.num.FromU64U32.from (x &&& 8388607#u32)) (by rw [fraction]; exact f0)
        rw [fraction] at zeros
        step as ⟨top, htop, _⟩
        have topValue : top.val = Nat.log 2 (x.val % 8388608) := by rw [htop, zeros]; agrind
        step as ⟨i6, hi6⟩
        step as ⟨i7, hi7, _⟩
        step as ⟨i9, hi9, _⟩
        step as ⟨i10, hi10, _⟩
        have expField : i7.val = (874 + Nat.log 2 (x.val % 8388608)) * 4503599627370496 := by
          rw [hi7, hi6, core.convert.num.FromU64U32.from_val_eq, topValue, Nat.shiftLeft_eq, p52, size]
          exact Nat.mod_eq_of_lt (by agrind)
        have shifted : i10.val = x.val % 8388608 * 2 ^ (52 - Nat.log 2 (x.val % 8388608)) := by
          rw [hi10, fraction, Nat.shiftLeft_eq, size, hi9, topValue]
          exact Nat.mod_eq_of_lt (by agrind)
        simp only [UScalar.val_or, UScalar.val_and, signValue, expField, shifted, l52, m52]
        generalize x.val % 8388608 * 2 ^ (52 - Nat.log 2 (x.val % 8388608)) = scaled at lower upper ⊢
        generalize Nat.log 2 (x.val % 8388608) = top at topFits ⊢
        have masked : scaled % 4503599627370496 = scaled - 4503599627370496 := by agrind
        rw [masked, orAdd (high := x.val / 2147483648 * 9223372036854775808)
            (low := (874 + top) * 4503599627370496) (k := 63) (by agrind) (by agrind),
          orAdd (low := scaled - 4503599627370496) (k := 52) (by agrind) (by agrind)]
        simp only [p63, p52]

/-- `widen` keeps every binary32 value, including both zeros, subnormals, infinities and NaN. -/
theorem extractedWidenPreserves (x : U32) :
    widen x ⦃ out => preservesWidening (decode binary32 x.val) (decode binary64 out.val) ⦄ := by
  apply WP.spec_mono (extractedWidenValue x)
  intro out value
  rw [value]
  exact widenNatPreserves x.val (by scalar_tac)

end StreamNumericAck.Widen
