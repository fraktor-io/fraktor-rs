import HeavyQueueGuard
import Mathlib.Data.Nat.Log
import StreamNumericAck.Specification
import StreamNumericAck.Rounding
import StreamNumericAck.Layout

namespace StreamNumericAck.IntegerRounding

open StreamNumericAck.Specification

/-- The significand the encoder keeps for magnitude `m` with `fw` fraction bits: exact when it
fits, otherwise rounded once on the grid of the binade of `m`. -/
def roundedSignificand (fw m : Nat) : Nat :=
  if Nat.log 2 m ≤ fw then m * 2 ^ (fw - Nat.log 2 m)
  else RoundSpec.byRemainder m (2 ^ (Nat.log 2 m - fw))

/-- The value the encoding of `m` denotes, in units of the least binary64 subnormal. -/
def roundedUnits (fw m : Nat) : Nat :=
  if Nat.log 2 m ≤ fw then m * 2 ^ 1074
  else roundedSignificand fw m * 2 ^ (Nat.log 2 m - fw) * 2 ^ 1074

theorem scaledDistance (a b k : Nat) :
    absoluteDifference (a * k) (b * k) = absoluteDifference a b * k := by
  unfold absoluteDifference
  rw [← Nat.sub_mul, ← Nat.sub_mul, ← Nat.add_mul]

/-- No multiple of the spacing is nearer than the grid choice; an equally near one is the same
point or the choice is even. -/
theorem gridNearest (m u sig k : Nat) (spacing : 0 < u) (grid : RoundSpec.nearestEvenGrid m u sig) :
    absoluteDifference m (sig * u) < absoluteDifference m (k * u) ∨
      (absoluteDifference m (sig * u) = absoluteDifference m (k * u) ∧ (k = sig ∨ sig % 2 = 0)) := by
  obtain ⟨lower, below, above, choice⟩ := grid
  have step : (lower + 1) * u = lower * u + u := by rw [Nat.add_mul, Nat.one_mul]
  unfold RoundSpec.preferred RoundSpec.distance at choice
  unfold absoluteDifference
  rw [step] at above choice
  rcases Nat.lt_or_ge k lower with smaller | atLeast
  · have far : k * u + u ≤ lower * u := by
      have := Nat.mul_le_mul_right u (show k + 1 ≤ lower by agrind)
      rwa [Nat.add_mul, Nat.one_mul] at this
    left
    rcases choice with ⟨rfl, _⟩ | ⟨rfl, pref⟩
    · grind
    · rw [step]; grind
  · rcases Nat.lt_or_ge k (lower + 2) with near | larger
    · rcases (show k = lower ∨ k = lower + 1 by agrind) with rfl | rfl
      · rcases choice with ⟨rfl, _⟩ | ⟨rfl, pref⟩
        · exact Or.inr ⟨rfl, Or.inl rfl⟩
        · rw [step]
          rcases pref with strict | ⟨tie, even⟩
          · left; agrind
          · exact Or.inr ⟨by agrind, Or.inr even⟩
      · rcases choice with ⟨rfl, pref⟩ | ⟨rfl, _⟩
        · rw [step]
          rcases pref with strict | ⟨tie, even⟩
          · left; agrind
          · exact Or.inr ⟨by agrind, Or.inr even⟩
        · exact Or.inr ⟨rfl, Or.inl rfl⟩
    · have far : lower * u + u + u ≤ k * u := by
        have := Nat.mul_le_mul_right u larger
        rw [Nat.add_mul] at this
        agrind
      left
      rcases choice with ⟨rfl, pref⟩ | ⟨rfl, _⟩
      · agrind
      · rw [step]; agrind

/-- Over every value `c * 2 ^ t` with a significand of at most `fw + 1` bits, the encoder's
value is nearest to `m`; an equally near one is the same value or the kept significand is even. -/
theorem roundedNearest (fw m c t : Nat) (positive : 0 < m) (cFits : c < 2 ^ (fw + 1)) :
    absoluteDifference (m * 2 ^ 1074) (roundedUnits fw m) <
        absoluteDifference (m * 2 ^ 1074) (c * 2 ^ t) ∨
      (absoluteDifference (m * 2 ^ 1074) (roundedUnits fw m) =
          absoluteDifference (m * 2 ^ 1074) (c * 2 ^ t) ∧
        (c * 2 ^ t = roundedUnits fw m ∨ roundedSignificand fw m % 2 = 0)) := by
  unfold roundedUnits
  by_cases exact : Nat.log 2 m ≤ fw
  · rw [ite_eq_left exact]
    unfold absoluteDifference
    by_cases same : c * 2 ^ t = m * 2 ^ 1074
    · exact Or.inr ⟨by agrind, Or.inl same⟩
    · left; agrind
  · rw [ite_eq_right exact]
    have rounding : roundedSignificand fw m = RoundSpec.byRemainder m (2 ^ (Nat.log 2 m - fw)) := by
      unfold roundedSignificand; rw [ite_eq_right exact]
    rw [rounding]
    generalize hE : Nat.log 2 m = e at exact ⊢
    have low : 2 ^ e ≤ m := by rw [← hE]; exact Nat.pow_log_le_self 2 (by agrind)
    have spacing : 0 < 2 ^ (e - fw) := Nat.two_pow_pos _
    have grid := RoundSpec.byRemainder_meets_grid m (2 ^ (e - fw)) spacing
    generalize RoundSpec.byRemainder m (2 ^ (e - fw)) = sig at grid ⊢
    have binade : 2 ^ fw * 2 ^ (e - fw) = 2 ^ e := by
      rw [← Nat.pow_add]; congr 1; agrind
    have K : 0 < 2 ^ 1074 := Nat.two_pow_pos _
    rcases Nat.lt_or_ge (c * 2 ^ t) (2 ^ e * 2 ^ 1074) with under | over
    · have atLower := gridNearest m (2 ^ (e - fw)) sig (2 ^ fw) spacing grid
      rw [binade] at atLower
      have nearer : absoluteDifference m (sig * 2 ^ (e - fw)) ≤ m - 2 ^ e := by
        have lowerDistance : absoluteDifference m (2 ^ e) = m - 2 ^ e := by
          unfold absoluteDifference; agrind
        rw [lowerDistance] at atLower
        agrind
      have scaled := Nat.mul_le_mul_right (2 ^ 1074) nearer
      rw [Nat.sub_mul] at scaled
      have ordered := Nat.mul_le_mul_right (2 ^ 1074) low
      left
      rw [scaledDistance]
      generalize absoluteDifference m (sig * 2 ^ (e - fw)) * 2 ^ 1074 = D at scaled ⊢
      unfold absoluteDifference
      agrind
    · have exponent : e - fw + 1074 ≤ t := by
        by_contra short
        have below : c * 2 ^ t < 2 ^ e * 2 ^ 1074 :=
          calc c * 2 ^ t < 2 ^ (fw + 1) * 2 ^ t := Nat.mul_lt_mul_of_pos_right cFits (Nat.two_pow_pos _)
            _ ≤ 2 ^ (fw + 1) * 2 ^ (e - fw + 1073) :=
              Nat.mul_le_mul_left _ (Nat.pow_le_pow_right (by decide) (by agrind))
            _ = 2 ^ e * 2 ^ 1074 := by
              rw [← Nat.pow_add, ← Nat.pow_add, show fw + 1 + (e - fw + 1073) = e + 1074 by agrind]
        agrind
      have powers : 2 ^ t = 2 ^ (t - (e - fw + 1074)) * 2 ^ (e - fw) * 2 ^ 1074 := by
        rw [← Nat.pow_add, ← Nat.pow_add, show t - (e - fw + 1074) + (e - fw) + 1074 = t by agrind]
      have multiple : c * 2 ^ t = c * 2 ^ (t - (e - fw + 1074)) * 2 ^ (e - fw) * 2 ^ 1074 := by
        rw [powers]; simp only [Nat.mul_assoc]
      rw [multiple, scaledDistance, scaledDistance]
      generalize c * 2 ^ (t - (e - fw + 1074)) = k
      rcases gridNearest m (2 ^ (e - fw)) sig k spacing grid with strict | ⟨tie, choice⟩
      · exact Or.inl (Nat.mul_lt_mul_of_pos_right strict K)
      · refine Or.inr ⟨by rw [tie], ?_⟩
        rcases choice with rfl | even
        · exact Or.inl rfl
        · exact Or.inr even

theorem significandRange (fw m : Nat) (positive : 0 < m) :
    2 ^ fw ≤ roundedSignificand fw m ∧ roundedSignificand fw m ≤ 2 ^ (fw + 1) ∧
      (Nat.log 2 m ≤ fw → roundedSignificand fw m < 2 ^ (fw + 1)) := by
  have low := Nat.pow_log_le_self 2 positive.ne'
  have high := Nat.lt_pow_succ_log_self (by decide : 1 < 2) m
  unfold roundedSignificand
  generalize Nat.log 2 m = e at low high ⊢
  by_cases exact : e ≤ fw
  · rw [ite_eq_left exact]
    have up : 2 ^ e * 2 ^ (fw - e) = 2 ^ fw := by
      rw [← Nat.pow_add, show e + (fw - e) = fw by agrind]
    have top : 2 ^ (e + 1) * 2 ^ (fw - e) = 2 ^ (fw + 1) := by
      rw [← Nat.pow_add, show e + 1 + (fw - e) = fw + 1 by agrind]
    have a := Nat.mul_le_mul_right (2 ^ (fw - e)) low
    have b := Nat.mul_lt_mul_of_pos_right high (Nat.two_pow_pos (fw - e))
    rw [up] at a
    rw [top] at b
    exact ⟨a, b.le, fun _ => b⟩
  · rw [ite_eq_right exact]
    have spacing : 0 < 2 ^ (e - fw) := Nat.two_pow_pos _
    have binade : 2 ^ fw * 2 ^ (e - fw) = 2 ^ e := by
      rw [← Nat.pow_add, show fw + (e - fw) = e by agrind]
    have binade1 : 2 ^ (fw + 1) * 2 ^ (e - fw) = 2 ^ (e + 1) := by
      rw [← Nat.pow_add, show fw + 1 + (e - fw) = e + 1 by agrind]
    have q1 : 2 ^ fw ≤ m / 2 ^ (e - fw) := (Nat.le_div_iff_mul_le spacing).2 (by rw [binade]; exact low)
    have q2 : m / 2 ^ (e - fw) < 2 ^ (fw + 1) :=
      (Nat.div_lt_iff_lt_mul spacing).2 (by rw [binade1]; exact high)
    unfold RoundSpec.byRemainder
    simp only
    split
    · exact ⟨by agrind, by agrind, fun h => absurd h exact⟩
    · exact ⟨by agrind, by agrind, fun h => absurd h exact⟩

/-- The kept significand split into the fraction field and the carry into the exponent. -/
theorem encodedFields (fw m : Nat) (positive : 0 < m) :
    roundedSignificand fw m / 2 ^ (fw + 1) ≤ 1 ∧ roundedSignificand fw m % 2 ^ fw < 2 ^ fw ∧
      (roundedSignificand fw m / 2 ^ (fw + 1) = 1 → roundedSignificand fw m % 2 ^ fw = 0 ∧
        ¬ Nat.log 2 m ≤ fw ∧ roundedSignificand fw m = 2 ^ (fw + 1)) ∧
      (roundedSignificand fw m / 2 ^ (fw + 1) = 0 →
        2 ^ fw + roundedSignificand fw m % 2 ^ fw = roundedSignificand fw m) := by
  obtain ⟨lo, hi, exactHi⟩ := significandRange fw m positive
  generalize roundedSignificand fw m = sig at lo hi exactHi ⊢
  have double : 2 ^ (fw + 1) = 2 ^ fw * 2 := Nat.pow_succ 2 fw
  have unit : 0 < 2 ^ fw := Nat.two_pow_pos fw
  refine ⟨?_, Nat.mod_lt _ unit, ?_, ?_⟩
  · rw [Nat.div_le_iff_le_mul_add_pred (Nat.two_pow_pos _)]; agrind
  · intro carry
    have full : sig = 2 ^ (fw + 1) := by
      by_contra other
      have : sig / 2 ^ (fw + 1) = 0 := Nat.div_eq_of_lt (lt_of_le_of_ne hi other)
      agrind
    refine ⟨?_, fun h => by have := exactHi h; agrind, full⟩
    rw [full, double, Nat.mul_mod_right]
  · intro noCarry
    have below : sig < 2 ^ (fw + 1) := by
      by_contra large
      have : 1 ≤ sig / 2 ^ (fw + 1) := (Nat.le_div_iff_mul_le (Nat.two_pow_pos _)).2 (by agrind)
      agrind
    rw [Nat.mod_eq_sub_mod lo, Nat.mod_eq_of_lt (by agrind)]
    agrind

theorem encodedUnits (fw bias m : Nat) (positive : 0 < m) (fwSmall : fw ≤ 1074) :
    units (2 ^ fw + roundedSignificand fw m % 2 ^ fw)
        (((Nat.log 2 m + bias + roundedSignificand fw m / 2 ^ (fw + 1) : Nat) : Int) - bias - fw) =
      roundedUnits fw m := by
  obtain ⟨carryFits, -, carried, kept⟩ := encodedFields fw m positive
  unfold units roundedUnits
  generalize hs : roundedSignificand fw m = sig at carryFits carried kept ⊢
  generalize hE : Nat.log 2 m = e
  rcases Nat.le_one_iff_eq_zero_or_eq_one.mp carryFits with noCarry | carry
  · rw [kept noCarry, noCarry]
    have power : (((e + bias + 0 : Nat) : Int) - bias - fw) + 1074 = ((e + 1074 - fw : Nat) : Int) := by
      agrind
    rw [power, Int.toNat_natCast]
    by_cases exact : e ≤ fw
    · rw [ite_eq_left exact]
      have exactSig : sig = m * 2 ^ (fw - e) := by
        rw [← hs]; unfold roundedSignificand; rw [hE, ite_eq_left exact]
      rw [exactSig, Nat.mul_assoc, ← Nat.pow_add, show fw - e + (e + 1074 - fw) = 1074 by agrind]
    · rw [ite_eq_right exact, Nat.mul_assoc, ← Nat.pow_add, show e - fw + 1074 = e + 1074 - fw by agrind]
  · obtain ⟨zero, notExact, full⟩ := carried carry
    rw [hE] at notExact
    rw [zero, carry, Nat.add_zero, ite_eq_right notExact, full]
    have power : (((e + bias + 1 : Nat) : Int) - bias - fw) + 1074 = ((e + 1 + 1074 - fw : Nat) : Int) := by
      agrind
    rw [power, Int.toNat_natCast, ← Nat.pow_add, ← Nat.pow_add, ← Nat.pow_add,
      show fw + (e + 1 + 1074 - fw) = fw + 1 + (e - fw) + 1074 by agrind]

theorem encodedParity (fw m : Nat) (positive : 0 < m) (fwPos : 1 ≤ fw)
    (even : roundedSignificand fw m % 2 = 0) :
    (2 ^ fw + roundedSignificand fw m % 2 ^ fw) % 2 = 0 := by
  obtain ⟨carryFits, -, carried, kept⟩ := encodedFields fw m positive
  rcases Nat.le_one_iff_eq_zero_or_eq_one.mp carryFits with noCarry | carry
  · rw [kept noCarry]; exact even
  · rw [(carried carry).1, Nat.add_zero]
    obtain ⟨k, hk⟩ : ∃ k, fw = k + 1 := ⟨fw - 1, by agrind⟩
    rw [hk, Nat.pow_succ, Nat.mul_mod_left]

theorem decodedCoefficient (format : Format) (bits : Nat) (negative : Bool) (c : Nat) (p : Int)
    (decoded : decode format bits = .finite negative c p) : c < 2 ^ (format.fractionWidth + 1) := by
  unfold decode at decoded
  simp only at decoded
  have field : fractionField format bits < 2 ^ format.fractionWidth := Nat.mod_lt _ (Nat.two_pow_pos _)
  have double : 2 ^ (format.fractionWidth + 1) = 2 ^ format.fractionWidth * 2 :=
    Nat.pow_succ 2 _
  split at decoded
  · split at decoded <;> cases decoded
  · cases decoded
    split <;> agrind

/-- The encoding the domain builds for integer `n`, as arithmetic on its fields. -/
def integerBitsNat (format : Format) (n : Int) : Nat :=
  if n = 0 then 0
  else
    let fw := format.fractionWidth
    let sig := roundedSignificand fw n.natAbs
    (if n < 0 then 2 ^ (fw + format.exponentWidth) else 0) +
      (Nat.log 2 n.natAbs + format.bias + sig / 2 ^ (fw + 1)) * 2 ^ fw + sig % 2 ^ fw

theorem roundsFromFields (format : Format) (fw bias : Nat) (widths : format.fractionWidth = fw)
    (biased : format.bias = bias) (fwPos : 1 ≤ fw) (fwSmall : fw ≤ 1074) (n : Int) (nonzero : n ≠ 0)
    (bits : Nat) (valid : validBits format bits)
    (decoded : decode format bits =
      .finite (decide (n < 0)) (2 ^ fw + roundedSignificand fw n.natAbs % 2 ^ fw)
        (((Nat.log 2 n.natAbs + bias + roundedSignificand fw n.natAbs / 2 ^ (fw + 1) : Nat) : Int) -
          bias - fw)) :
    roundsIntegerDirectly format n bits := by
  have positive : 0 < n.natAbs := Int.natAbs_pos.mpr nonzero
  unfold roundsIntegerDirectly
  refine ⟨valid, ?_⟩
  rw [decoded]
  refine ⟨rfl, ?_⟩
  intro other _
  rcases decodedOther : decode format other with ⟨negative', c', p'⟩ | _ | _
  · intro _
    have cFits := decodedCoefficient format other negative' c' p' decodedOther
    rw [widths] at cFits
    simp only
    rw [encodedUnits fw bias n.natAbs positive fwSmall]
    rcases roundedNearest fw n.natAbs c' ((p' + 1074).toNat) positive cFits with strict | ⟨tie, choice⟩
    · exact Or.inl strict
    · refine Or.inr ⟨tie, ?_⟩
      rcases choice with same | even
      · exact Or.inl same
      · exact Or.inr (encodedParity fw n.natAbs positive fwPos even)
  · trivial
  · trivial

theorem magnitudeExponent (n : Int) (nonzero : n ≠ 0) (range : n.natAbs ≤ 2 ^ 63) :
    Nat.log 2 n.natAbs ≤ 63 := by
  by_contra large
  have := Nat.pow_log_le_self 2 (Int.natAbs_pos.mpr nonzero).ne'
  have : 2 ^ 64 ≤ 2 ^ Nat.log 2 n.natAbs := Nat.pow_le_pow_right (by decide) (by agrind)
  agrind

theorem zeroEncoding (format : Format) (power : Int)
    (decoded : decode format 0 = .finite false 0 power) (valid : validBits format 0) :
    roundsIntegerDirectly format 0 0 := by
  unfold roundsIntegerDirectly
  refine ⟨valid, ?_⟩
  rw [decoded]
  refine ⟨rfl, ?_⟩
  intro other _
  rcases decode format other with ⟨negative', c', p'⟩ | _ | _
  · intro _
    simp only [units, Nat.zero_mul, Int.natAbs_zero]
    by_cases same : absoluteDifference 0 0 = absoluteDifference 0 (c' * 2 ^ (p' + 1074).toNat)
    · exact Or.inr ⟨same, by simp⟩
    · left; unfold absoluteDifference at same ⊢; agrind
  · trivial
  · trivial

theorem binary32Rounds (n : Int) (range : n.natAbs ≤ 2 ^ 63) :
    roundsIntegerDirectly binary32 n (integerBitsNat binary32 n) := by
  by_cases zero : n = 0
  · subst zero
    have decoded := Layout.decodeBinary32Fields 0 0 0 (by decide) (by decide)
    simp only [Nat.zero_mul, Nat.add_zero] at decoded
    have bits : integerBitsNat binary32 0 = 0 := by simp [integerBitsNat]
    rw [bits]
    exact zeroEncoding binary32 (-149) decoded (Nat.two_pow_pos _)
  · have positive : 0 < n.natAbs := Int.natAbs_pos.mpr zero
    have exponentFits := magnitudeExponent n zero range
    obtain ⟨carryFits, fractionFits, -, -⟩ := encodedFields 23 n.natAbs positive
    have unit : (2 : Nat) ^ 23 = 8388608 := rfl
    have bits : integerBitsNat binary32 n =
        (if n < 0 then (1 : Nat) else 0) * 2147483648 +
          (Nat.log 2 n.natAbs + 127 + roundedSignificand 23 n.natAbs / 2 ^ (23 + 1)) * 8388608 +
          roundedSignificand 23 n.natAbs % 2 ^ 23 := by
      unfold integerBitsNat
      rw [ite_eq_right zero]
      split <;> rfl
    have negative : decide ((if n < 0 then (1 : Nat) else 0) = 1) = decide (n < 0) := by
      split <;> simp_all
    rw [bits]
    apply roundsFromFields binary32 23 127 rfl rfl (by decide) (by decide) n zero
    · have total : (2 : Nat) ^ (binary32.fractionWidth + binary32.exponentWidth + 1) = 4294967296 := rfl
      unfold validBits
      rw [total]
      have fractionSmall := lt_of_lt_of_eq fractionFits unit
      generalize roundedSignificand 23 n.natAbs % 2 ^ 23 = fraction at fractionSmall ⊢
      generalize roundedSignificand 23 n.natAbs / 2 ^ (23 + 1) = carry at carryFits ⊢
      generalize Nat.log 2 n.natAbs = e at exponentFits ⊢
      split <;> agrind
    · rw [Layout.decodeBinary32Fields _ _ _ (by agrind) (lt_of_lt_of_eq fractionFits unit),
        ite_eq_right (by agrind), ite_eq_right (by agrind), negative, unit]
      congr 1
      agrind

theorem binary64Rounds (n : Int) (range : n.natAbs ≤ 2 ^ 63) :
    roundsIntegerDirectly binary64 n (integerBitsNat binary64 n) := by
  by_cases zero : n = 0
  · subst zero
    have decoded := Layout.decodeBinary64Fields 0 0 0 (by decide) (by decide)
    simp only [Nat.zero_mul, Nat.add_zero] at decoded
    have bits : integerBitsNat binary64 0 = 0 := by simp [integerBitsNat]
    rw [bits]
    exact zeroEncoding binary64 (-1074) decoded (Nat.two_pow_pos _)
  · have positive : 0 < n.natAbs := Int.natAbs_pos.mpr zero
    have exponentFits := magnitudeExponent n zero range
    obtain ⟨carryFits, fractionFits, -, -⟩ := encodedFields 52 n.natAbs positive
    have unit : (2 : Nat) ^ 52 = 4503599627370496 := rfl
    have bits : integerBitsNat binary64 n =
        (if n < 0 then (1 : Nat) else 0) * 9223372036854775808 +
          (Nat.log 2 n.natAbs + 1023 + roundedSignificand 52 n.natAbs / 2 ^ (52 + 1)) * 4503599627370496 +
          roundedSignificand 52 n.natAbs % 2 ^ 52 := by
      unfold integerBitsNat
      rw [ite_eq_right zero]
      split <;> rfl
    have negative : decide ((if n < 0 then (1 : Nat) else 0) = 1) = decide (n < 0) := by
      split <;> simp_all
    rw [bits]
    apply roundsFromFields binary64 52 1023 rfl rfl (by decide) (by decide) n zero
    · have total : (2 : Nat) ^ (binary64.fractionWidth + binary64.exponentWidth + 1) = 18446744073709551616 := rfl
      unfold validBits
      rw [total]
      have fractionSmall := lt_of_lt_of_eq fractionFits unit
      generalize roundedSignificand 52 n.natAbs % 2 ^ 52 = fraction at fractionSmall ⊢
      generalize roundedSignificand 52 n.natAbs / 2 ^ (52 + 1) = carry at carryFits ⊢
      generalize Nat.log 2 n.natAbs = e at exponentFits ⊢
      split <;> agrind
    · rw [Layout.decodeBinary64Fields _ _ _ (by agrind) (lt_of_lt_of_eq fractionFits unit),
        ite_eq_right (by agrind), ite_eq_right (by agrind), negative, unit]
      congr 1
      agrind

/-- An opposite-sign finite value `-W` lies `T + W` from the target `T` on the signed line, and
the rounded value is never farther than the zero of its own sign; so the opposite side is never
nearer, and as near only when it is a zero and the result is zero too or has an even significand. -/
theorem oppositeSignNotNearer (format : Format) (n : Int) (bits zeroBits : Nat) (zeroPower : Int)
    (rounds : roundsIntegerDirectly format n bits) (zeroValid : validBits format zeroBits)
    (zeroDecode : decode format zeroBits = .finite (decide (n < 0)) 0 zeroPower)
    (negative : Bool) (coefficient : Nat) (power : Int)
    (decoded : decode format bits = .finite negative coefficient power)
    (other : Nat) (negative' : Bool) (coefficient' : Nat) (power' : Int)
    (otherDecode : decode format other = .finite negative' coefficient' power') (opposite : negative' ≠ negative) :
    absoluteDifference (n.natAbs * 2 ^ 1074) (units coefficient power) ≤
        n.natAbs * 2 ^ 1074 + units coefficient' power' ∧
      (absoluteDifference (n.natAbs * 2 ^ 1074) (units coefficient power) =
          n.natAbs * 2 ^ 1074 + units coefficient' power' →
        units coefficient' power' = 0 ∧ (units coefficient power = 0 ∨ coefficient % 2 = 0)) := by
  have _ := otherDecode
  have _ := opposite
  unfold roundsIntegerDirectly at rounds
  rw [decoded] at rounds
  obtain ⟨-, rest⟩ := rounds
  dsimp only at rest
  obtain ⟨sameSign, nearest⟩ := rest
  have toZero := nearest zeroBits zeroValid
  rw [zeroDecode] at toZero
  dsimp only at toZero
  have zero : units 0 zeroPower = 0 := by simp [units]
  have choice := toZero sameSign.symm
  simp only [zero] at choice
  have toTarget : absoluteDifference (n.natAbs * 2 ^ 1074) 0 = n.natAbs * 2 ^ 1074 := by
    unfold absoluteDifference; agrind
  rw [toTarget] at choice
  generalize n.natAbs * 2 ^ 1074 = target at choice ⊢
  generalize absoluteDifference target (units coefficient power) = actual at choice ⊢
  constructor
  · rcases choice with strict | ⟨tie, -⟩ <;> agrind
  · intro tie
    rcases choice with strict | ⟨equal, same⟩
    · agrind
    · refine ⟨by agrind, ?_⟩
      rcases same with same | even
      · exact Or.inl same.symm
      · exact Or.inr even

theorem binary32OppositeSign (n : Int) (range : n.natAbs ≤ 2 ^ 63) (coefficient : Nat) (power : Int)
    (decoded : decode binary32 (integerBitsNat binary32 n) = .finite (decide (n < 0)) coefficient power)
    (other : Nat) (negative' : Bool) (coefficient' : Nat) (power' : Int)
    (otherDecode : decode binary32 other = .finite negative' coefficient' power')
    (opposite : negative' ≠ decide (n < 0)) :
    absoluteDifference (n.natAbs * 2 ^ 1074) (units coefficient power) ≤
        n.natAbs * 2 ^ 1074 + units coefficient' power' ∧
      (absoluteDifference (n.natAbs * 2 ^ 1074) (units coefficient power) =
          n.natAbs * 2 ^ 1074 + units coefficient' power' →
        units coefficient' power' = 0 ∧ (units coefficient power = 0 ∨ coefficient % 2 = 0)) := by
  have zeroDecode := Layout.decodeBinary32Fields (if n < 0 then 1 else 0) 0 0 (by decide) (by decide)
  simp only [Nat.zero_mul, Nat.add_zero, ite_eq_right (by decide : ¬ (0 : Nat) = 255), ite_eq_left rfl] at zeroDecode
  have sign : decide ((if n < 0 then (1 : Nat) else 0) = 1) = decide (n < 0) := by split <;> simp_all
  rw [sign] at zeroDecode
  exact oppositeSignNotNearer binary32 n _ _ _ (binary32Rounds n range)
    (by unfold validBits; show _ < 4294967296; split <;> agrind) zeroDecode _ _ _ decoded other negative'
    coefficient' power' otherDecode opposite

theorem binary64OppositeSign (n : Int) (range : n.natAbs ≤ 2 ^ 63) (coefficient : Nat) (power : Int)
    (decoded : decode binary64 (integerBitsNat binary64 n) = .finite (decide (n < 0)) coefficient power)
    (other : Nat) (negative' : Bool) (coefficient' : Nat) (power' : Int)
    (otherDecode : decode binary64 other = .finite negative' coefficient' power')
    (opposite : negative' ≠ decide (n < 0)) :
    absoluteDifference (n.natAbs * 2 ^ 1074) (units coefficient power) ≤
        n.natAbs * 2 ^ 1074 + units coefficient' power' ∧
      (absoluteDifference (n.natAbs * 2 ^ 1074) (units coefficient power) =
          n.natAbs * 2 ^ 1074 + units coefficient' power' →
        units coefficient' power' = 0 ∧ (units coefficient power = 0 ∨ coefficient % 2 = 0)) := by
  have zeroDecode := Layout.decodeBinary64Fields (if n < 0 then 1 else 0) 0 0 (by decide) (by decide)
  simp only [Nat.zero_mul, Nat.add_zero, ite_eq_right (by decide : ¬ (0 : Nat) = 2047), ite_eq_left rfl] at zeroDecode
  have sign : decide ((if n < 0 then (1 : Nat) else 0) = 1) = decide (n < 0) := by split <;> simp_all
  rw [sign] at zeroDecode
  exact oppositeSignNotNearer binary64 n _ _ _ (binary64Rounds n range)
    (by unfold validBits; show _ < 18446744073709551616; split <;> agrind) zeroDecode _ _ _ decoded other negative'
    coefficient' power' otherDecode opposite

end StreamNumericAck.IntegerRounding
