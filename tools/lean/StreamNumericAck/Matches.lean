import HeavyQueueGuard
import StreamNumericAck.Generated
import StreamNumericAck.Specification
import StreamNumericAck.Equality
import StreamNumericAck.EqualitySemantics
import StreamNumericAck.IntegerRounding
import StreamNumericAck.IntegerExtraction
import StreamNumericAck.Widen

namespace StreamNumericAck.Matches

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.actor_interop.numeric_ack
open StreamNumericAck.Specification StreamNumericAck.Equality StreamNumericAck.IntegerRounding

/-- Scala's numeric `==` between the values of two acknowledgements: both sides compared in the
wider type, an integer rounded to it directly (`binary32Rounds`, `binary64Rounds`) and a float
widened exactly (`widenNatPreserves`). It holds no reference identity, so a NaN never matches here:
the same boxed number that `BoxesRunTime.equals` accepts first is decided before this comparison,
outside the extracted code (`is_same_shared_float` in the stream kernel). -/
def specMatches : NumericAck → NumericAck → Prop
  | .Integer a, .Integer b => a.val = b.val
  | .Float a, .Float b => sameValue (decode binary32 a.val) (decode binary32 b.val)
  | .Double a, .Double b => sameValue (decode binary64 a.val) (decode binary64 b.val)
  | .Float a, .Integer b | .Integer b, .Float a =>
      sameValue (decode binary32 a.val) (decode binary32 (integerBitsNat binary32 b.val))
  | .Double a, .Integer b | .Integer b, .Double a =>
      sameValue (decode binary64 a.val) (decode binary64 (integerBitsNat binary64 b.val))
  | .Double a, .Float b | .Float b, .Double a =>
      sameValue (decode binary64 a.val) (decode binary64 (Widen.widenNat b.val))

theorem extractedBinary32EqualWide (a b : U64) :
    equal_bits a b 2147483648#u64 2139095040#u64 ⦃ out => out = fieldEqual 8388608 255 a.val b.val ⦄ := by
  unfold equal_bits
  have hmask : (2147483648#u64 : U64) - (1#u64 : U64) = ok 2147483647#u64 := by rfl
  have masked (x : Nat) : x &&& 2147483647 = x % 2147483648 :=
    Nat.and_two_pow_sub_one_eq_mod x 31
  simp [hmask, lift, masked, UScalar.eq_equiv, binary32BitRelation]
  split_ifs <;> simp_all [WP.spec_ok]

theorem integerRange (n : I64) : n.val.natAbs ≤ 2 ^ 63 := by
  have bounds := n.hBounds
  have half : (2 : Int) ^ (IScalarTy.I64.numBits - 1) = 9223372036854775808 := by rfl
  rw [half] at bounds
  agrind

theorem bits32Valid (n : I64) : integerBitsNat binary32 n.val < 4294967296 :=
  (binary32Rounds n.val (integerRange n)).1

theorem bits64Valid (n : I64) : integerBitsNat binary64 n.val < 18446744073709551616 :=
  (binary64Rounds n.val (integerRange n)).1

theorem u32Valid (x : U32) : x.val < 4294967296 := by scalar_tac

theorem u64Valid (x : U64) : x.val < 18446744073709551616 := by scalar_tac

/-- The extracted `NumericAck::matches` decides `specMatches` for every pair of acknowledgement
values. Reference identity is outside its scope. -/
theorem extractedMatches (x y : NumericAck) :
    NumericAck.matches x y ⦃ out => (out = true ↔ specMatches x y) ⦄ := by
  have size : U64.size = 18446744073709551616 := by simp [U64.size, U64.numBits]
  have sign32 (i : U64) (h : i.val = 1 <<< 31 % U64.size) : i = 2147483648#u64 :=
    UScalar.eq_of_val_eq (by rw [h, size]; rfl)
  have sign64 (i : U64) (h : i.val = 1 <<< 63 % U64.size) : i = 9223372036854775808#u64 :=
    UScalar.eq_of_val_eq (by rw [h, size]; rfl)
  cases x <;> cases y <;> unfold NumericAck.matches <;> simp only [lift, bind_ok]
  · rename_i a b
    simp only [WP.spec_ok, specMatches, decide_eq_true_iff]
    exact ⟨fun h => by rw [h], IScalar.eq_of_val_eq⟩
  · rename_i a b
    step with IntegerExtraction.extractedBinary32Bits as ⟨bits, hbits⟩
    step as ⟨i2, hi2⟩
    rw [sign32 i2 hi2]
    apply WP.spec_mono (extractedBinary32EqualWide _ _)
    intro out hout
    rw [hout, hbits, core.convert.num.FromU64U32.from_val_eq]
    exact EqualitySemantics.binary32FieldEqual _ _ (u32Valid b) (bits32Valid a)
  · rename_i a b
    step with IntegerExtraction.extractedBinary64Bits as ⟨bits, hbits⟩
    step as ⟨i1, hi1⟩
    rw [sign64 i1 hi1]
    apply WP.spec_mono (extractedBinary64Equal _ _)
    intro out hout
    rw [hout, hbits]
    exact EqualitySemantics.binary64FieldEqual _ _ (u64Valid b) (bits64Valid a)
  · rename_i a b
    step with IntegerExtraction.extractedBinary32Bits as ⟨bits, hbits⟩
    step as ⟨i2, hi2⟩
    rw [sign32 i2 hi2]
    apply WP.spec_mono (extractedBinary32EqualWide _ _)
    intro out hout
    rw [hout, hbits, core.convert.num.FromU64U32.from_val_eq]
    exact EqualitySemantics.binary32FieldEqual _ _ (u32Valid a) (bits32Valid b)
  · rename_i a b
    step as ⟨i2, hi2⟩
    rw [sign32 i2 hi2]
    apply WP.spec_mono (extractedBinary32EqualWide _ _)
    intro out hout
    rw [hout, core.convert.num.FromU64U32.from_val_eq, core.convert.num.FromU64U32.from_val_eq]
    exact EqualitySemantics.binary32FieldEqual _ _ (u32Valid a) (u32Valid b)
  · rename_i a b
    step with Widen.extractedWidenValue as ⟨wide, hwide⟩
    step as ⟨i1, hi1⟩
    rw [sign64 i1 hi1]
    apply WP.spec_mono (extractedBinary64Equal _ _)
    intro out hout
    simp only [specMatches]
    rw [hout, ← hwide]
    exact EqualitySemantics.binary64FieldEqual _ _ (u64Valid b) (u64Valid wide)
  · rename_i a b
    step with IntegerExtraction.extractedBinary64Bits as ⟨bits, hbits⟩
    step as ⟨i1, hi1⟩
    rw [sign64 i1 hi1]
    apply WP.spec_mono (extractedBinary64Equal _ _)
    intro out hout
    rw [hout, hbits]
    exact EqualitySemantics.binary64FieldEqual _ _ (u64Valid a) (bits64Valid b)
  · rename_i a b
    step with Widen.extractedWidenValue as ⟨wide, hwide⟩
    step as ⟨i1, hi1⟩
    rw [sign64 i1 hi1]
    apply WP.spec_mono (extractedBinary64Equal _ _)
    intro out hout
    simp only [specMatches]
    rw [hout, ← hwide]
    exact EqualitySemantics.binary64FieldEqual _ _ (u64Valid a) (u64Valid wide)
  · rename_i a b
    step as ⟨i, hi⟩
    rw [sign64 i hi]
    apply WP.spec_mono (extractedBinary64Equal _ _)
    intro out hout
    rw [hout]
    exact EqualitySemantics.binary64FieldEqual _ _ (u64Valid a) (u64Valid b)

end StreamNumericAck.Matches
