import HeavyQueueGuard
import StreamNumericAck.Specification

namespace StreamNumericAck.Layout

open StreamNumericAck.Specification

theorem decodeBinary64Fields (sign exponent fraction : Nat)
    (exponentFits : exponent < 2048) (fractionFits : fraction < 4503599627370496) :
    decode binary64 (sign * 9223372036854775808 + exponent * 4503599627370496 + fraction) =
      (if exponent = 2047 then
        if fraction = 0 then .infinity (decide (sign = 1)) else .nan
       else
         if exponent = 0 then .finite (decide (sign = 1)) fraction (-1074)
         else .finite (decide (sign = 1)) (4503599627370496 + fraction) ((exponent : Int) - 1075)) := by
  have p63 : (2 : Nat) ^ (52 + 11) = 9223372036854775808 := by decide
  have p52 : (2 : Nat) ^ 52 = 4503599627370496 := by decide
  have p11 : (2 : Nat) ^ 11 = 2048 := by decide
  have packed := packedFields sign exponent fraction 2048 4503599627370496 exponentFits fractionFits
  rw [show (2048 : Nat) * 4503599627370496 = 9223372036854775808 from rfl] at packed
  obtain ⟨signDecode, expDecode, fracDecode⟩ := packed
  simp only [decode, binary64, exponentField, fractionField, p63, p52, p11, signDecode, expDecode, fracDecode]
  by_cases top : exponent = 2047
  · subst top
    rfl
  · have notSpecial : ¬ exponent + 1 = 2048 := by grind
    rw [ite_eq_right notSpecial, ite_eq_right top]
    by_cases zero : exponent = 0
    · subst zero
      rfl
    · rw [ite_eq_right zero, ite_eq_right zero, ite_eq_right zero]
      congr 1
      grind

theorem decodeBinary32Fields (sign exponent fraction : Nat)
    (exponentFits : exponent < 256) (fractionFits : fraction < 8388608) :
    decode binary32 (sign * 2147483648 + exponent * 8388608 + fraction) =
      (if exponent = 255 then
        if fraction = 0 then .infinity (decide (sign = 1)) else .nan
       else
         if exponent = 0 then .finite (decide (sign = 1)) fraction (-149)
         else .finite (decide (sign = 1)) (8388608 + fraction) ((exponent : Int) - 150)) := by
  have p31 : (2 : Nat) ^ (23 + 8) = 2147483648 := by decide
  have p23 : (2 : Nat) ^ 23 = 8388608 := by decide
  have p8 : (2 : Nat) ^ 8 = 256 := by decide
  have packed := packedFields sign exponent fraction 256 8388608 exponentFits fractionFits
  rw [show (256 : Nat) * 8388608 = 2147483648 from rfl] at packed
  obtain ⟨signDecode, expDecode, fracDecode⟩ := packed
  simp only [decode, binary32, exponentField, fractionField, p31, p23, p8, signDecode, expDecode, fracDecode]
  by_cases top : exponent = 255
  · subst top
    rfl
  · have notSpecial : ¬ exponent + 1 = 256 := by grind
    rw [ite_eq_right notSpecial, ite_eq_right top]
    by_cases zero : exponent = 0
    · subst zero
      rfl
    · rw [ite_eq_right zero, ite_eq_right zero, ite_eq_right zero]
      congr 1
      grind

end StreamNumericAck.Layout
