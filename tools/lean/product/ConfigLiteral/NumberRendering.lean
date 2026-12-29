-- SPDX-License-Identifier: Apache-2.0
import ConfigLiteral.Funs

/-! Numeric round trips (EARS-CDOC-032, `specs/forward/config_document/ears.yaml:191-196`).
Pekko v2.0.0 delegates rendering to config 1.4.9 (`actor/src/main/scala/org/apache/pekko/util/Helpers.scala:192`,
`project/Dependencies.scala:63`). Its `config/src/test/scala/com/typesafe/config/impl/ConfigTest.scala:1170-1178`
requires equality after parsing the rendered configuration.

IEEE 754-2019 §§3.4, 3.6 give binary64 a sign, an 11-bit exponent biased by 1023 and a
52-bit fraction. Infinities have a maximal exponent and zero fraction. The first power of
two above the signed 64-bit range has exponent 63 and zero fraction. Recompose the fields
by Euclidean division to compare them with the extracted cases. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open literal.number_rendering

def zeroFractionAt (bits : Std.U64) (negative : Bool) (exponent : Nat) : Prop :=
  bits.val / 2 ^ 52 = (if negative then 2 ^ 11 else 0) + exponent ∧ bits.val % 2 ^ 52 = 0

private theorem zeroFractionAt_iff (bits : Std.U64) (negative : Bool) (exponent : Nat) :
    zeroFractionAt bits negative exponent ↔
      bits.val = 2 ^ 52 * ((if negative then 2 ^ 11 else 0) + exponent) := by
  unfold zeroFractionAt
  constructor
  · rintro ⟨high, low⟩
    have eq := Nat.div_add_mod bits.val (2 ^ 52)
    rw [high, low, Nat.add_zero] at eq
    exact eq.symm
  · intro eq
    simp [eq]

/-- The four choices partition all binary64 encodings, including both zeros and all NaNs. -/
theorem number_rendering_spec (bits : Std.U64) :
    (NumberRendering.from_bits bits = ok .PositiveInfinity ↔ zeroFractionAt bits false (2 ^ 11 - 1)) ∧
    (NumberRendering.from_bits bits = ok .NegativeInfinity ↔ zeroFractionAt bits true (2 ^ 11 - 1)) ∧
    (NumberRendering.from_bits bits = ok .TwoTo63 ↔ zeroFractionAt bits false (1023 + 63)) ∧
    (NumberRendering.from_bits bits = ok .Display ↔
      ¬zeroFractionAt bits false (2 ^ 11 - 1) ∧ ¬zeroFractionAt bits true (2 ^ 11 - 1) ∧
      ¬zeroFractionAt bits false (1023 + 63)) := by
  unfold NumberRendering.from_bits
  split
  · simp [zeroFractionAt_iff]
    decide
  · simp [zeroFractionAt_iff]
    decide
  · simp [zeroFractionAt_iff]
    decide
  · rename_i hp hn ht
    have pos : ¬zeroFractionAt bits false (2 ^ 11 - 1) :=
      fun h => hp (UScalar.eq_of_val_eq ((zeroFractionAt_iff ..).mp h))
    have neg : ¬zeroFractionAt bits true (2 ^ 11 - 1) :=
      fun h => hn (UScalar.eq_of_val_eq ((zeroFractionAt_iff ..).mp h))
    have pow : ¬zeroFractionAt bits false (1023 + 63) :=
      fun h => ht (UScalar.eq_of_val_eq ((zeroFractionAt_iff ..).mp h))
    simp only [pos, neg, pow]
    simp

/-- Every NaN payload, quiet or signaling and of either sign, has a nonzero fraction. -/
theorem nonzero_fraction_uses_display (bits : Std.U64) (fraction : bits.val % 2 ^ 52 ≠ 0) :
    NumberRendering.from_bits bits = ok .Display := by
  apply (number_rendering_spec bits).2.2.2.mpr
  exact ⟨fun h => fraction h.2, fun h => fraction h.2, fun h => fraction h.2⟩

end fraktor_config_domain
