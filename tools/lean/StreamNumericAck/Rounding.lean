import HeavyQueueGuard
import StreamNumericAck.Generated

namespace RoundSpec

def distance (x y : Nat) : Nat := (x - y) + (y - x)

def preferred (value spacing first second : Nat) : Prop :=
  distance value (first * spacing) < distance value (second * spacing) ∨
    (distance value (first * spacing) = distance value (second * spacing) ∧ first % 2 = 0)

def nearestEvenGrid (value spacing result : Nat) : Prop :=
  ∃ lower,
    lower * spacing ≤ value ∧ value < (lower + 1) * spacing ∧
    ((result = lower ∧ preferred value spacing lower (lower + 1)) ∨
     (result = lower + 1 ∧ preferred value spacing (lower + 1) lower))

def byRemainder (value spacing : Nat) : Nat :=
  let q := value / spacing
  let r := value % spacing
  if r > spacing - r ∨ (r = spacing - r ∧ q % 2 = 1) then q + 1 else q

theorem byRemainder_meets_grid (value spacing : Nat) (nonzero : 0 < spacing) :
    nearestEvenGrid value spacing (byRemainder value spacing) := by
  let q := value / spacing
  let r := value % spacing
  have divide : r + q * spacing = value := by
    simpa [q, r, Nat.mul_comm] using Nat.mod_add_div value spacing
  have remainder_lt : r < spacing := Nat.mod_lt value nonzero
  have adjacent : (q + 1) * spacing = q * spacing + spacing := by
    rw [Nat.add_mul, Nat.one_mul]
  have lower_le : q * spacing ≤ value := by agrind
  have upper_gt : value < (q + 1) * spacing := by agrind
  have lower_dist : distance value (q * spacing) = r := by
    unfold distance
    agrind
  have upper_dist : distance value ((q + 1) * spacing) = spacing - r := by
    unfold distance
    agrind
  refine ⟨q, lower_le, upper_gt, ?_⟩
  change
    ((if r > spacing - r ∨ (r = spacing - r ∧ q % 2 = 1) then q + 1 else q) = q ∧
      preferred value spacing q (q + 1)) ∨
    ((if r > spacing - r ∨ (r = spacing - r ∧ q % 2 = 1) then q + 1 else q) = q + 1 ∧
      preferred value spacing (q + 1) q)
  by_cases up : r > spacing - r ∨ (r = spacing - r ∧ q % 2 = 1)
  · right
    simp only [ite_eq_left up, true_and, preferred, lower_dist, upper_dist]
    rcases up with nearer | ⟨tie, odd⟩
    · exact Or.inl nearer
    · exact Or.inr ⟨tie.symm, by agrind⟩
  · left
    simp only [ite_eq_right up, true_and, preferred, lower_dist, upper_dist]
    have not_farther : r ≤ spacing - r := by agrind
    by_cases tie : r = spacing - r
    · exact Or.inr ⟨tie, by agrind⟩
    · exact Or.inl (by agrind)

theorem double_rounding_witness :
    let n := 2 ^ 62 + 2 ^ 38 + 1
    byRemainder n (2 ^ 39) ≠ byRemainder (byRemainder n (2 ^ 10) * 2 ^ 10) (2 ^ 39) := by
  decide


end RoundSpec

namespace RoundCorrespondence

open Aeneas Aeneas.Std Result

theorem rustRoundValue (m u : Std.U64) (positive : 0 < u.val) (bounded : m.val ≤ 2 ^ 63) :
    fraktor_stream_kernel_domain.actor_interop.numeric_ack.round_units m u ⦃ out => out.val = RoundSpec.byRemainder m.val u.val ⦄ := by
  have remainderSmall := Nat.mod_lt m.val positive
  have quotientSmall := Nat.div_le_self m.val u.val
  have hone : (1#u64).val = 1 := by decide
  unfold fraktor_stream_kernel_domain.actor_interop.numeric_ack.round_units
  step as ⟨q, hq⟩
  step as ⟨r, hr⟩
  step as ⟨d, hd⟩
  split
  · rename_i greater
    have hv := (UScalar.lt_equiv d r).1 greater
    have up : m.val % u.val > u.val - m.val % u.val ∨
        (m.val % u.val = u.val - m.val % u.val ∧ m.val / u.val % 2 = 1) := Or.inl (by agrind)
    step as ⟨out, hout⟩
    simp [RoundSpec.byRemainder, up]; agrind
  · rename_i notGreater
    have hnot : ¬ d.val < r.val := fun h => notGreater ((UScalar.lt_equiv d r).2 h)
    have hle : m.val % u.val ≤ u.val - m.val % u.val := by agrind
    split
    · rename_i equal
      have hv := UScalar.val_eq_of_eq equal
      have tie : m.val % u.val = u.val - m.val % u.val := by agrind
      step as ⟨parity, hp⟩
      split
      · rename_i odd
        have hodd := UScalar.val_eq_of_eq odd
        rw [hone] at hodd
        have up : m.val % u.val > u.val - m.val % u.val ∨
            (m.val % u.val = u.val - m.val % u.val ∧ m.val / u.val % 2 = 1) := Or.inr ⟨tie, by agrind⟩
        step as ⟨out, hout⟩
        simp [RoundSpec.byRemainder, up]; agrind
      · rename_i notOdd
        have heven : parity.val ≠ 1 := by
          intro h
          apply notOdd
          exact UScalar.eq_of_val_eq (h.trans hone.symm)
        have notUp : ¬ (m.val % u.val > u.val - m.val % u.val ∨
            (m.val % u.val = u.val - m.val % u.val ∧ m.val / u.val % 2 = 1)) := by agrind
        simp [WP.spec_ok, RoundSpec.byRemainder, notUp]; agrind
    · rename_i notEqual
      have hne : r.val ≠ d.val := fun h => notEqual (UScalar.eq_of_val_eq h)
      have notTie : m.val % u.val ≠ u.val - m.val % u.val := by agrind
      have notUp : ¬ (m.val % u.val > u.val - m.val % u.val ∨
          (m.val % u.val = u.val - m.val % u.val ∧ m.val / u.val % 2 = 1)) := by agrind
      simp [WP.spec_ok, RoundSpec.byRemainder, notUp]; agrind

theorem rustRoundMeetsGrid (m u : Std.U64) (positive : 0 < u.val) (bounded : m.val ≤ 2 ^ 63) :
    fraktor_stream_kernel_domain.actor_interop.numeric_ack.round_units m u ⦃ out => RoundSpec.nearestEvenGrid m.val u.val out.val ⦄ := by
  apply WP.spec_mono (rustRoundValue m u positive bounded)
  intro out equality
  rw [equality]
  exact RoundSpec.byRemainder_meets_grid m.val u.val positive


end RoundCorrespondence

namespace StreamNumericAck.IntegerParts

open Aeneas Aeneas.Std

theorem signedMagnitude (n : I64) :
    (if n < 0#i64 then core.num.U64.wrapping_sub 0#u64 (IScalar.hcast .U64 n)
      else IScalar.hcast .U64 n).val = n.val.natAbs := by
  have bounds : -9223372036854775808 ≤ n.val ∧ n.val < 9223372036854775808 := by
    scalar_tac
  simp only [IScalar.lt_equiv]
  have hzero : (0#i64).val = 0 := by rfl
  rw [hzero]
  split
  · rename_i neg
    simp only [core.num.U64.wrapping_sub_val_eq, UScalar.size_def, UScalarTy.U64_numBits_eq,
      IScalar.hcast_val_eq]
    have z : (0#u64).val = 0 := by rfl
    simp only [z, Nat.zero_add]
    agrind
  · simp only [IScalar.hcast_val_eq, UScalarTy.U64_numBits_eq]
    agrind

theorem floorExponent (n : U64) (nonzero : n.val ≠ 0) :
    (core.num.U64.leading_zeros n).val = 63 - Nat.log 2 n.val := by
  have hz : n.bv ≠ 0 := by
    intro h
    exact nonzero (by show n.bv.toNat = 0; simp [h])
  change (BitVec.ofNat 32 (BitVec.leadingZeros n.bv)).toNat = _
  simp only [BitVec.toNat_ofNat, BitVec.leadingZeros, hz, ↓reduceIte]
  have hlog : BitVec.toNat n.bv = n.val := rfl
  rw [hlog]
  have small : 64 - Nat.log 2 n.val - 1 < 2 ^ 32 := by agrind
  rw [Nat.mod_eq_of_lt small]
  agrind

end StreamNumericAck.IntegerParts
