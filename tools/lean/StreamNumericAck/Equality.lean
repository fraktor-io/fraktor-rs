import HeavyQueueGuard
import StreamNumericAck.Generated

namespace StreamNumericAck.Equality

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.actor_interop.numeric_ack

def fieldEqual (unit maxExp a b : Nat) : Bool :=
  let sign (x : Nat) := x / (unit * (maxExp + 1))
  let exponent (x : Nat) := x / unit % (maxExp + 1)
  let fraction (x : Nat) := x % unit
  decide (
    ¬ (exponent a = maxExp ∧ fraction a ≠ 0) ∧
    ¬ (exponent b = maxExp ∧ fraction b ≠ 0) ∧
    ((exponent a = 0 ∧ fraction a = 0 ∧ exponent b = 0 ∧ fraction b = 0) ∨
      (sign a = sign b ∧ exponent a = exponent b ∧ fraction a = fraction b)))

theorem binary64BitRelation (a b : Nat) :
    fieldEqual 4503599627370496 2047 a b =
      (decide (a % 9223372036854775808 ≤ 9218868437227405312) &&
       decide (b % 9223372036854775808 ≤ 9218868437227405312) &&
       (decide (a = b) || (decide (a % 9223372036854775808 = 0) && decide (b % 9223372036854775808 = 0)))) := by
  apply Bool.eq_iff_iff.mpr
  simp only [fieldEqual, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq]
  grind

theorem binary32BitRelation (a b : Nat) :
    fieldEqual 8388608 255 a b =
      (decide (a % 2147483648 ≤ 2139095040) &&
       decide (b % 2147483648 ≤ 2139095040) &&
       (decide (a = b) || (decide (a % 2147483648 = 0) && decide (b % 2147483648 = 0)))) := by
  apply Bool.eq_iff_iff.mpr
  simp only [fieldEqual, Bool.and_eq_true, Bool.or_eq_true, decide_eq_true_eq]
  grind

theorem extractedBinary64Equal (a b : U64) :
    equal_bits a b 9223372036854775808#u64 9218868437227405312#u64 ⦃ out =>
      out = fieldEqual 4503599627370496 2047 a.val b.val ⦄ := by
  unfold equal_bits
  have hmask : (9223372036854775808#u64 : U64) - (1#u64 : U64) = ok 9223372036854775807#u64 := by rfl
  have masked (x : Nat) : x &&& 9223372036854775807 = x % 9223372036854775808 :=
    Nat.and_two_pow_sub_one_eq_mod x 63
  simp [hmask, lift, masked, UScalar.eq_equiv, binary64BitRelation]
  split_ifs <;> simp_all [WP.spec_ok]

theorem extractedBinary32Equal (a b : U32) :
    equal_bits (core.convert.num.FromU64U32.from a) (core.convert.num.FromU64U32.from b)
      2147483648#u64 2139095040#u64 ⦃ out =>
      out = fieldEqual 8388608 255 a.val b.val ⦄ := by
  unfold equal_bits
  have hmask : (2147483648#u64 : U64) - (1#u64 : U64) = ok 2147483647#u64 := by rfl
  have masked (x : Nat) : x &&& 2147483647 = x % 2147483648 :=
    Nat.and_two_pow_sub_one_eq_mod x 31
  simp [hmask, lift, masked, UScalar.eq_equiv, binary32BitRelation]
  split_ifs <;> simp_all [WP.spec_ok]

end StreamNumericAck.Equality
