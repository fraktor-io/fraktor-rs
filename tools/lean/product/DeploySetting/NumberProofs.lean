import Mathlib.Tactic.Ring
import Mathlib.Order.Monotone.Basic
import RestartHistory.Funs
import DeploySetting.NumberSpec

/-! Proofs about `NumberValue`, `NumberEquality` and `NumberSpelling`
(`crates/actor/domain/src/actor/number_setting/`, #3667), by which `DeploymentValue` of the actor kernel compares the
numbers of two deployments (`Deployer.scala:146-156`). No theorem leaves out an input: a number is any integer of 64
bits or any 64 bits of a double, the infinities and NaN among them, and a spelling is any list of bytes. -/

namespace DeploySetting.NumberProofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DeploySetting.NumberSpec
open actor.number_setting

set_option exponentiation.threshold 1200

/-! ## The units of a double -/

private theorem one_pos : 0 < one := Nat.two_pow_pos 1074

/- Informal: the next magnitude has either the next fraction under the same exponent or the fraction zero under the
next exponent, which doubles the scale. -/
private theorem units_lt_succ (m : Nat) : units m < units (m + 1) := by
  have hm := Nat.div_add_mod m (2 ^ 52)
  have hf : m % 2 ^ 52 < 2 ^ 52 := Nat.mod_lt _ (by decide)
  unfold units
  generalize he : m / 2 ^ 52 = e at *
  generalize hr : m % 2 ^ 52 = f at *
  by_cases hlast : f + 1 < 2 ^ 52
  · have h1 : (m + 1) / 2 ^ 52 = e := by scalar_tac
    have h2 : (m + 1) % 2 ^ 52 = f + 1 := by scalar_tac
    rw [h1, h2]
    split
    · exact Nat.lt_succ_self f
    · exact Nat.mul_lt_mul_of_pos_right (by scalar_tac) (Nat.two_pow_pos _)
  · have h1 : (m + 1) / 2 ^ 52 = e + 1 := by scalar_tac
    have h2 : (m + 1) % 2 ^ 52 = 0 := by scalar_tac
    rw [h1, h2]
    simp only [Nat.add_sub_cancel, Nat.succ_ne_zero, ite_false, Nat.add_zero]
    cases e with
    | zero => simp only [ite_true, Nat.pow_zero, Nat.mul_one]; exact hf
    | succ e =>
      simp only [Nat.succ_ne_zero, ite_false, Nat.add_sub_cancel]
      calc (2 ^ 52 + f) * 2 ^ e < (2 ^ 52 * 2) * 2 ^ e :=
            Nat.mul_lt_mul_of_pos_right (by scalar_tac) (Nat.two_pow_pos _)
        _ = 2 ^ 52 * 2 ^ (e + 1) := by rw [Nat.pow_succ]; ring

theorem units_strict_mono : StrictMono units := strictMono_nat_of_lt_succ units_lt_succ

private theorem units_zero : units 0 = 0 := by simp [units]

private theorem units_of_one : units (1023 * 2 ^ 52) = one := by
  have h1 : 1023 * 2 ^ 52 / 2 ^ 52 = 1023 := by decide
  have h2 : 1023 * 2 ^ 52 % 2 ^ 52 = 0 := by decide
  rw [units, h1, h2, one]
  simp only [show ¬(1023 = 0) by decide, ite_false, Nat.add_zero, ← Nat.pow_add]

private theorem units_of_too_large : units (1086 * 2 ^ 52) = 2 ^ 63 * one := by
  have h1 : 1086 * 2 ^ 52 / 2 ^ 52 = 1086 := by decide
  have h2 : 1086 * 2 ^ 52 % 2 ^ 52 = 0 := by decide
  rw [units, h1, h2, one]
  simp only [show ¬(1086 = 0) by decide, ite_false, Nat.add_zero, ← Nat.pow_add]

/-! ## The integer that a double is -/

private theorem sign_eq : number_value.NumberValue.SIGN ⦃ i => i.val = 2 ^ 63 ⦄ := by
  unfold number_value.NumberValue.SIGN
  step as ⟨i, hi⟩
  rw [hi]; simp [U64.size, U64.numBits]

private theorem exponent_eq : number_value.NumberValue.EXPONENT ⦃ i => i.val = 2 ^ 52 ⦄ := by
  unfold number_value.NumberValue.EXPONENT
  step as ⟨i, hi⟩
  rw [hi]; simp [U64.size, U64.numBits]

private theorem infinite_eq : number_value.NumberValue.INFINITE ⦃ i => i.val = 2047 * 2 ^ 52 ⦄ := by
  unfold number_value.NumberValue.INFINITE
  step as ⟨i, hi⟩
  rw [hi]; simp [U64.size, U64.numBits]

private theorem no_fraction_eq : number_value.NumberValue.NO_FRACTION ⦃ i => i.val = 1075 ⦄ := by
  unfold number_value.NumberValue.NO_FRACTION number_value.NumberValue.ONE
  step as ⟨i, hi⟩
  scalar_tac

private theorem too_large_eq : number_value.NumberValue.TOO_LARGE ⦃ i => i.val = 1086 ⦄ := by
  unfold number_value.NumberValue.TOO_LARGE number_value.NumberValue.ONE
  step as ⟨i, hi⟩
  scalar_tac

/-- `whole` is the integer up to `2 ^ 63` that has the units of `magnitude`, if there is one. -/
private def IsWhole (magnitude : Nat) (whole : Option Nat) : Prop :=
  ∀ w, w ≤ 2 ^ 63 → (whole = some w ↔ units magnitude = w * one)

private theorem is_whole_some {m w : Nat} (h : units m = w * one) : IsWhole m (some w) := by
  intro v _
  rw [h, Nat.mul_left_inj one_pos.ne', Option.some.injEq]

private theorem is_whole_none {m : Nat} (h : ∀ w, w ≤ 2 ^ 63 → units m ≠ w * one) : IsWhole m none :=
  fun w hw => ⟨fun e => (by cases e), fun e => absurd e (h w hw)⟩

/-- Below the exponent of one there is no integer but zero. -/
private theorem is_whole_small {m : Nat} (h0 : m ≠ 0) (h : m < 1023 * 2 ^ 52) : IsWhole m none := by
  refine is_whole_none fun w _ e => ?_
  have low := units_strict_mono (Nat.pos_of_ne_zero h0)
  have high := units_strict_mono h
  rw [units_zero, e] at low
  rw [units_of_one, e] at high
  have hw : 1 ≤ w := Nat.pos_of_mul_pos_right low
  exact absurd (Nat.le_mul_of_pos_left one hw) (Nat.not_le.mpr high)

/-- Above `2 ^ 63` there is no integer of 64 bits. -/
private theorem is_whole_large {m : Nat} (h : 1086 * 2 ^ 52 < m) : IsWhole m none := by
  refine is_whole_none fun w hw e => ?_
  have low := units_strict_mono h
  rw [units_of_too_large, e] at low
  exact absurd (Nat.mul_le_mul_right one hw) (Nat.not_le.mpr low)

/- Informal: from the exponent of one on, the scale is `one` divided by the unit of the last place. -/
private theorem units_split {e f k : Nat} (hf : f < 2 ^ 52) (he : 1023 ≤ e) (hk : e + k = 1075) :
    units (e * 2 ^ 52 + f) * 2 ^ k = (2 ^ 52 + f) * one := by
  have h1 : (e * 2 ^ 52 + f) / 2 ^ 52 = e := by scalar_tac
  have h2 : (e * 2 ^ 52 + f) % 2 ^ 52 = f := by scalar_tac
  rw [units, h1, h2, one, ite_eq_right (by scalar_tac), Nat.mul_assoc, ← Nat.pow_add,
    show e - 1 + k = 1074 by scalar_tac]

private theorem units_scaled {e f k : Nat} (hf : f < 2 ^ 52) (hk : e = 1075 + k) :
    units (e * 2 ^ 52 + f) = (2 ^ 52 + f) * 2 ^ k * one := by
  have h1 : (e * 2 ^ 52 + f) / 2 ^ 52 = e := by scalar_tac
  have h2 : (e * 2 ^ 52 + f) % 2 ^ 52 = f := by scalar_tac
  rw [units, h1, h2, one, ite_eq_right (by scalar_tac), Nat.mul_assoc, ← Nat.pow_add,
    show e - 1 = k + 1074 by scalar_tac]

private theorem split_iff {u s k w : Nat} (h : u * 2 ^ k = s * one) : u = w * one ↔ s = w * 2 ^ k := by
  rw [← Nat.mul_left_inj (Nat.two_pow_pos k).ne', h, Nat.mul_right_comm, Nat.mul_left_inj one_pos.ne']

private theorem shifted {x k : Nat} (h : x * 2 ^ k < 2 ^ 64) : x <<< k % U64.size = x * 2 ^ k := by
  rw [Nat.shiftLeft_eq]
  exact Nat.mod_eq_of_lt (by simpa [U64.size, U64.numBits] using h)

private theorem one_eq : number_value.NumberValue.ONE.val = 1023 := by
  rw [number_value.NumberValue.ONE]; rfl

theorem whole_magnitude_spec (m : Std.U64) :
    number_value.NumberValue.whole_magnitude m ⦃ o =>
      IsWhole m.val (o.map (·.val)) ∧ ∀ w, o = some w → w.val ≤ 2 ^ 63 ⦄ := by
  have hparts := Nat.div_add_mod' m.val (2 ^ 52)
  have hfrac : m.val % 2 ^ 52 < 2 ^ 52 := Nat.mod_lt _ (by decide)
  have hone := one_eq
  unfold number_value.NumberValue.whole_magnitude
  apply WP.spec_bind exponent_eq
  intro i hi
  step as ⟨e, he⟩
  step as ⟨f, hf⟩
  step as ⟨s, hs⟩
  rw [hi] at he hf hs
  rw [← he, ← hf] at hparts
  rw [← hf] at hfrac
  clear he hf hi
  have hbig : s.val < 2 ^ 53 := by scalar_tac
  split
  · rename_i h0
    simp only [WP.spec_ok, h0]
    exact ⟨is_whole_some (by simp [units_zero]), by rintro w ⟨⟩; decide⟩
  rename_i h0
  have h0' : m.val ≠ 0 := by scalar_tac
  split
  · rename_i hsmall
    simp only [WP.spec_ok]
    have hsmall' : m.val < 1023 * 2 ^ 52 := by scalar_tac
    exact ⟨is_whole_small h0' hsmall', by rintro w ⟨⟩⟩
  rename_i hsmall
  have hlow : 1023 ≤ e.val := by scalar_tac
  clear hsmall hone h0
  apply WP.spec_bind no_fraction_eq
  intro i1 hi1
  split
  · rename_i hlt
    step as ⟨k, hk⟩
    have hk' : e.val + k.val = 1075 := by scalar_tac
    have hpow : 2 ^ k.val ≤ 2 ^ 52 := Nat.pow_le_pow_right (by decide) (by scalar_tac)
    have hsplit := units_split hfrac hlow hk'
    rw [hparts, ← hs] at hsplit
    step as ⟨unit, hunit⟩
    rw [shifted (by scalar_tac), Nat.one_mul] at hunit
    have hpos : 0 < unit.val := by rw [hunit]; exact Nat.two_pow_pos _
    step as ⟨rest, hrest⟩
    split
    · rename_i hz
      have hz' : s.val % 2 ^ k.val = 0 := by rw [← hunit, ← hrest, hz]; rfl
      step as ⟨whole, hwhole⟩
      rw [hunit] at hwhole
      have heq : s.val = whole.val * 2 ^ k.val := by
        rw [hwhole, Nat.div_mul_cancel (Nat.dvd_of_mod_eq_zero hz')]
      refine ⟨is_whole_some ((split_iff hsplit).mpr heq), ?_⟩
      rintro w ⟨⟩
      rw [hwhole]
      exact (Nat.div_le_self _ _).trans (hbig.le.trans (by decide))
    · rename_i hz
      simp only [WP.spec_ok]
      refine ⟨is_whole_none fun w _ hw => hz ?_, by rintro w ⟨⟩⟩
      have heq := (split_iff hsplit).mp hw
      have : rest.val = 0 := by rw [hrest, hunit, heq, Nat.mul_mod_left]
      clear * - this
      scalar_tac
  rename_i hge
  apply WP.spec_bind too_large_eq
  intro i2 hi2
  split
  · rename_i hlt
    step as ⟨k, hk⟩
    have hten : k.val ≤ 10 := by scalar_tac
    have hk' : e.val = 1075 + k.val := by scalar_tac
    have hpow : 2 ^ k.val ≤ 2 ^ 10 := Nat.pow_le_pow_right (by decide) hten
    have hscaled := units_scaled hfrac hk'
    rw [hparts, ← hs] at hscaled
    have hbound : s.val * 2 ^ k.val < 2 ^ 63 := by
      calc s.val * 2 ^ k.val < 2 ^ 53 * 2 ^ k.val :=
            Nat.mul_lt_mul_of_pos_right hbig (Nat.two_pow_pos _)
        _ ≤ 2 ^ 53 * 2 ^ 10 := Nat.mul_le_mul_left _ hpow
    step as ⟨whole, hwhole⟩
    rw [shifted (hbound.trans (by decide))] at hwhole
    refine ⟨is_whole_some (by rw [hscaled, ← hwhole]), ?_⟩
    rintro w ⟨⟩
    rw [hwhole]
    exact hbound.le
  rename_i hge'
  split
  · rename_i heq
    split
    · rename_i hzero
      have hm : m.val = 1086 * 2 ^ 52 := by scalar_tac
      apply WP.spec_bind sign_eq
      intro w hw
      simp only [WP.spec_ok]
      refine ⟨is_whole_some (by rw [hm, units_of_too_large, ← hw]), ?_⟩
      rintro w ⟨⟩
      exact hw.le
    · rename_i hzero
      simp only [WP.spec_ok]
      have hm : 1086 * 2 ^ 52 < m.val := by scalar_tac
      exact ⟨is_whole_large hm, by rintro w ⟨⟩⟩
  · rename_i hne
    simp only [WP.spec_ok]
    have hm : 1086 * 2 ^ 52 < m.val := by scalar_tac
    exact ⟨is_whole_large hm, by rintro w ⟨⟩⟩

/-- The number that the kernel read. -/
def number : number_value.NumberValue → Number
  | .Integer n => .integer n.val
  | .Double bits => .double bits.val

/-- `whole` is the integer of 64 bits that a configuration keeps of `kept`, if it keeps one. -/
private def Keeps (kept : Value) (whole : Option Int) : Prop :=
  ∀ n : Int, -2 ^ 63 ≤ n → n < 2 ^ 63 → (whole = some n ↔ held kept = .finite (n * one))

private theorem finite_inj {a b : Int} : Value.finite (a * one) = .finite (b * one) ↔ a = b := by
  rw [Value.finite.injEq, mul_left_inj' (Int.natCast_ne_zero.mpr one_pos.ne')]

private theorem held_integer {n : Int} (h : n < 2 ^ 63) : held (.finite (n * one)) = .finite (n * one) := by
  have hne : ¬n * one = 2 ^ 63 * one := by
    rw [mul_left_inj' (Int.natCast_ne_zero.mpr one_pos.ne')]
    exact h.ne
  rw [held, ite_eq_right hne]

private theorem held_largest : held (.finite (2 ^ 63 * one)) = .finite ((2 ^ 63 - 1) * one) := by
  rw [held, ite_eq_left rfl]

private theorem keeps_integer {n : Int} (h : n < 2 ^ 63) : Keeps (.finite (n * one)) (some n) := by
  intro v _ _
  rw [held_integer h, finite_inj, Option.some.injEq]

/-- What `NumberValue::whole` makes of the integer that the magnitude is. -/
private def signed (negative : Prop) [Decidable negative] (whole : Nat) : Int :=
  if whole < 2 ^ 63 then if negative then -whole else whole
  else if negative then -2 ^ 63 else 2 ^ 63 - 1

private theorem keeps_double {bits : Nat} {whole : Option Nat} (h : IsWhole (bits % 2 ^ 63) whole)
    (hle : ∀ w, whole = some w → w ≤ 2 ^ 63) :
    Keeps (ofBits bits) (whole.map (signed (2 ^ 63 ≤ bits))) := by
  by_cases hfinite : bits % 2 ^ 63 < 2047 * 2 ^ 52
  · have hvalue : ofBits bits = .finite (if 2 ^ 63 ≤ bits then -(units (bits % 2 ^ 63) : Int)
        else units (bits % 2 ^ 63)) := by
      simp only [ofBits, hfinite, ite_true, decide_eq_true_eq]
    rw [hvalue]
    cases whole with
    | some w =>
      have hw := hle w rfl
      have hunits : (units (bits % 2 ^ 63) : Int) = (w : Int) * one := by
        rw [(h w hw).mp rfl, Nat.cast_mul]
      rw [hunits, Option.map_some, signed]
      rcases hw.lt_or_eq with hlt | rfl
      · have hlt' : (w : Int) < 2 ^ 63 := by exact_mod_cast hlt
        rw [ite_eq_left hlt]
        split
        · rw [← Int.neg_mul]
          exact keeps_integer (by scalar_tac)
        · exact keeps_integer hlt'
      · rw [ite_eq_right (Nat.lt_irrefl _)]
        split
        · rw [← Int.neg_mul]
          exact keeps_integer (by decide)
        · intro n _ _
          rw [show ((2 ^ 63 : Nat) : Int) = 2 ^ 63 by decide, held_largest, finite_inj, Option.some.injEq]
    | none =>
      have hnone : ∀ w, w ≤ 2 ^ 63 → units (bits % 2 ^ 63) ≠ w * one := fun w hw e => by
        cases (h w hw).mpr e
      generalize units (bits % 2 ^ 63) = u at *
      intro n hlow hhigh
      rw [Option.map_none]
      refine iff_of_false (by rintro ⟨⟩) fun hkept => ?_
      split at hkept
      · have hne : ¬-(u : Int) = 2 ^ 63 * one := by
          have hpos : (0 : Int) < 2 ^ 63 * one := by exact_mod_cast Nat.mul_pos (Nat.two_pow_pos 63) one_pos
          intro e
          rw [← e] at hpos
          exact absurd (Int.natCast_nonneg u) (Int.not_le.mpr (Int.neg_pos.mp hpos))
        rw [held, ite_eq_right hne, Value.finite.injEq] at hkept
        have hu : (u : Int) = -n * one := by rw [Int.neg_mul, ← hkept, Int.neg_neg]
        have hn : 0 ≤ -n := by
          by_contra hneg
          have := Int.mul_neg_of_neg_of_pos (Int.not_le.mp hneg) (Int.natCast_pos.mpr one_pos)
          rw [← hu] at this
          exact absurd (Int.natCast_nonneg u) (Int.not_le.mpr this)
        obtain ⟨w, hw⟩ := Int.eq_ofNat_of_zero_le hn
        rw [hw] at hu
        exact hnone w (by scalar_tac) (by exact_mod_cast hu)
      · have hne : ¬(u : Int) = 2 ^ 63 * one := fun e => hnone (2 ^ 63) (Nat.le_refl _) (by exact_mod_cast e)
        rw [held, ite_eq_right hne, Value.finite.injEq] at hkept
        have hn : 0 ≤ n := by
          by_contra hneg
          have := Int.mul_neg_of_neg_of_pos (Int.not_le.mp hneg) (Int.natCast_pos.mpr one_pos)
          rw [← hkept] at this
          exact absurd (Int.natCast_nonneg u) (Int.not_le.mpr this)
        obtain ⟨w, rfl⟩ := Int.eq_ofNat_of_zero_le hn
        exact hnone w (by scalar_tac) (by exact_mod_cast hkept)
  · have hnone : whole = none := by
      cases whole with
      | none => rfl
      | some w =>
        have hw := hle w rfl
        cases (is_whole_large (m := bits % 2 ^ 63) (by scalar_tac) w hw).mpr ((h w hw).mp rfl)
    subst hnone
    intro n _ _
    simp only [ofBits, hfinite, ite_false, Option.map_none]
    refine iff_of_false (by rintro ⟨⟩) fun hkept => ?_
    split at hkept <;> cases hkept

theorem whole_spec (a : number_value.NumberValue) :
    number_value.NumberValue.whole a ⦃ o => Keeps (value (number a)) (o.map (·.val)) ⦄ := by
  cases a with
  | Integer n =>
    simp only [number_value.NumberValue.whole, WP.spec_ok, Option.map_some]
    exact keeps_integer (by scalar_tac)
  | Double bits =>
    unfold number_value.NumberValue.whole
    simp only
    apply WP.spec_bind sign_eq
    intro i hi
    step as ⟨m, hm⟩
    rw [hi] at hm
    apply WP.spec_bind (whole_magnitude_spec m)
    rintro o ⟨hwhole, hle⟩
    rw [hm] at hwhole
    have hkeeps : Keeps (value (number (.Double bits))) _ := keeps_double hwhole (by
      intro w hw
      obtain ⟨v, rfl, rfl⟩ := Option.map_eq_some_iff.mp hw
      exact hle v rfl)
    cases o with
    | none => simpa only [WP.spec_ok, Option.map_none] using hkeeps
    | some w =>
      have hw : w.val ≤ 2 ^ 63 := hle w rfl
      simp only [Option.map_some, signed] at hkeeps
      dsimp only
      split
      · rename_i hlt
        have hlt' : w.val < 2 ^ 63 := by scalar_tac
        have hcast : (UScalar.hcast .I64 w).val = w.val := by
          rw [UScalar.hcast_val_eq]
          exact Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)
        rw [ite_eq_left hlt'] at hkeeps
        simp only [lift, bind_ok]
        split
        · rename_i hneg
          rw [ite_eq_left (by scalar_tac)] at hkeeps
          have hmin : (UScalar.hcast .I64 w).val ≠ IScalar.min .I64 := by
            rw [hcast, IScalar.min]
            exact fun e => absurd (Int.natCast_nonneg w.val) (by rw [e]; decide)
          apply WP.spec_bind (IScalar.neg_step _ hmin)
          intro c hc
          simpa only [WP.spec_ok, Option.map_some, hc, hcast] using hkeeps
        · rename_i hneg
          rw [ite_eq_right (by scalar_tac)] at hkeeps
          simpa only [WP.spec_ok, Option.map_some, hcast] using hkeeps
      · rename_i hge
        rw [ite_eq_right (by scalar_tac)] at hkeeps
        split
        · rename_i hneg
          rw [ite_eq_left (by scalar_tac)] at hkeeps
          simp only [WP.spec_ok]
          exact hkeeps
        · rename_i hneg
          rw [ite_eq_right (by scalar_tac)] at hkeeps
          simp only [WP.spec_ok]
          exact hkeeps

/-! ## The comparison -/

private theorem held_of_not_whole {kept : Value} (h : Keeps kept none) : held kept = kept := by
  cases kept with
  | nan => rfl
  | infinity => rfl
  | finite u =>
    by_cases hu : u = 2 ^ 63 * one
    · subst hu
      cases (h (2 ^ 63 - 1) (by decide) (by decide)).mpr held_largest
    · rw [held, ite_eq_right hu]

private theorem not_zero_of_not_whole (h : Keeps (.finite 0) none) : False := by
  have hz : held (.finite 0) = .finite ((0 : Int) * one) := by
    have := held_integer (n := 0) (by decide)
    rw [Int.zero_mul] at this ⊢
    exact this
  cases (h 0 (by decide) (by decide)).mpr hz

/- Informal: two doubles that are no integer have one value only if their bits agree. The one pair that breaks this,
the two zeros, is an integer. -/
private theorem same_double_iff {l r : Nat} (hl : l < 2 ^ 64) (hr : r < 2 ^ 64) (kl : Keeps (ofBits l) none)
    (kr : Keeps (ofBits r) none) :
    Same (.double l) (.double r) ↔ l = r ∧ l % 2 ^ 63 ≤ 2047 * 2 ^ 52 := by
  unfold Same value
  rw [held_of_not_whole kl, held_of_not_whole kr]
  have hzero : ofBits l ≠ .finite 0 := fun e => not_zero_of_not_whole (e ▸ kl)
  constructor
  · rintro ⟨hvalue, hnan⟩
    unfold ofBits at hvalue hnan hzero
    dsimp only at hvalue hnan hzero
    have hle : l % 2 ^ 63 ≤ 2047 * 2 ^ 52 := by
      by_contra hgt
      rw [ite_eq_right (by scalar_tac), ite_eq_right (by scalar_tac)] at hnan
      exact hnan rfl
    refine ⟨?_, hle⟩
    simp only [decide_eq_true_eq] at hvalue hzero
    by_cases hfl : l % 2 ^ 63 < 2047 * 2 ^ 52
    · rw [ite_eq_left hfl] at hvalue hzero
      by_cases hfr : r % 2 ^ 63 < 2047 * 2 ^ 52
      · rw [ite_eq_left hfr, Value.finite.injEq] at hvalue
        have hmag (h : units (l % 2 ^ 63) = units (r % 2 ^ 63)) := units_strict_mono.injective h
        generalize hul : units (l % 2 ^ 63) = u at *
        generalize hur : units (r % 2 ^ 63) = v at *
        have hsign (h : u = 0) : False := hzero (by rw [h]; simp)
        split at hvalue <;> split at hvalue
        · have := hmag (by scalar_tac); scalar_tac
        · exact (hsign (by scalar_tac)).elim
        · exact (hsign (by scalar_tac)).elim
        · have := hmag (by scalar_tac); scalar_tac
      · rw [ite_eq_right hfr] at hvalue
        by_cases her : r % 2 ^ 63 = 2047 * 2 ^ 52
        · rw [ite_eq_left her] at hvalue; cases hvalue
        · rw [ite_eq_right her] at hvalue; cases hvalue
    · have hel : l % 2 ^ 63 = 2047 * 2 ^ 52 := Nat.le_antisymm hle (Nat.not_lt.mp hfl)
      rw [ite_eq_right hfl, ite_eq_left hel] at hvalue
      split at hvalue
      · cases hvalue
      · split at hvalue
        · rename_i her
          rw [Value.infinity.injEq, decide_eq_decide] at hvalue
          scalar_tac
        · cases hvalue
  · rintro ⟨rfl, hle⟩
    refine ⟨rfl, ?_⟩
    unfold ofBits
    dsimp only
    split
    · rintro ⟨⟩
    · rw [ite_eq_left (by scalar_tac)]
      rintro ⟨⟩

private theorem integer_is_whole {n : Std.I64} (h : Keeps (value (number (.Integer n))) none) : False := by
  cases (h n.val (by scalar_tac) (by scalar_tac)).mpr (held_integer (by scalar_tac))

private theorem ne_nan_of_held {kept : Value} {n : Int} (h : held kept = .finite n) : kept ≠ .nan := by
  rintro rfl
  cases h

/-- `is_same` always returns, and tells whether the configuration keeps one number of both. -/
theorem is_same_refines (a b : number_value.NumberValue) :
    number_value.NumberValue.is_same a b ⦃ same => same = true ↔ Same (number a) (number b) ⦄ := by
  unfold number_value.NumberValue.is_same
  apply WP.spec_bind (whole_spec a)
  intro o ha
  apply WP.spec_bind (whole_spec b)
  intro o1 hb
  cases o with
  | some l =>
    have hl := (ha l.val (by scalar_tac) (by scalar_tac)).mp rfl
    cases o1 with
    | some r =>
      have hr := (hb r.val (by scalar_tac) (by scalar_tac)).mp rfl
      simp only [WP.spec_ok, decide_eq_true_eq, Same, hl, hr, finite_inj, ne_nan_of_held hl, ne_eq, not_false_eq_true,
        and_true]
      exact IScalar.eq_equiv l r
    | none =>
      simp only [WP.spec_ok]
      refine iff_of_false (by decide) fun h => ?_
      cases (hb l.val (by scalar_tac) (by scalar_tac)).mpr (h.1 ▸ hl)
  | none =>
    cases o1 with
    | some r =>
      have hr := (hb r.val (by scalar_tac) (by scalar_tac)).mp rfl
      simp only [WP.spec_ok]
      refine iff_of_false (by decide) fun h => ?_
      cases (ha r.val (by scalar_tac) (by scalar_tac)).mpr (h.1.trans hr)
    | none =>
      cases a with
      | Integer n => exact (integer_is_whole ha).elim
      | Double l =>
        cases b with
        | Integer n => exact (integer_is_whole hb).elim
        | Double r =>
          have hsame := same_double_iff (by scalar_tac) (by scalar_tac) ha hb
          dsimp only
          split
          · rename_i heq
            apply WP.spec_bind sign_eq
            intro i hi
            step as ⟨m, hm⟩
            apply WP.spec_bind infinite_eq
            intro inf hinf
            simp only [WP.spec_ok, decide_eq_true_eq, number]
            rw [hsame, UScalar.le_equiv, hm, hi, hinf, heq]
            simp
          · rename_i hne
            simp only [WP.spec_ok, number]
            rw [hsame]
            exact iff_of_false (by decide) fun h => hne (UScalar.eq_of_val_eq h.1)

/-! ## The laws of an equality -/

theorem same_symm {a b : Number} (h : Same a b) : Same b a :=
  ⟨h.1.symm, fun e => h.2 (by
    have := h.1
    rw [e] at this
    cases hv : value a with
    | nan => rfl
    | infinity => rw [hv] at this; cases this
    | finite u => rw [hv] at this; simp only [held] at this; cases this)⟩

theorem same_trans {a b c : Number} (h : Same a b) (h' : Same b c) : Same a c := ⟨h.1.trans h'.1, h.2⟩

theorem same_refl_iff (a : Number) : Same a a ↔ value a ≠ .nan := ⟨And.right, fun h => ⟨rfl, h⟩⟩

/-! ## Numbers and texts -/

/-- What `decide` says, in the words of the specification. -/
def verdict : number_equality.NumberEquality → Verdict
  | .Equal => .equal
  | .Different => .different
  | .ByText => .byText

/-- `decide` always returns the one verdict that the specification allows. -/
theorem decide_refines (left right : Option number_value.NumberValue) :
    number_equality.NumberEquality.decide left right ⦃ v =>
      Decides (left.map number) (right.map number) (verdict v) ⦄ := by
  unfold number_equality.NumberEquality.decide
  cases left with
  | none => cases right <;> simp [verdict, Decides]
  | some l =>
    cases right with
    | none => simp [verdict, Decides]
    | some r =>
      apply WP.spec_bind (is_same_refines l r)
      intro same hsame
      cases same with
      | true => simpa [verdict, Decides] using hsame
      | false => simpa [verdict, Decides] using hsame

/-- The verdicts leave no other choice. -/
theorem decides_unique {left right : Option Number} {v w : Verdict} (hv : Decides left right v)
    (hw : Decides left right w) : v = w := by
  cases v <;> cases w <;> try rfl
  · exact absurd (hw.1.mpr (hv.1.mp rfl)) (by decide)
  · exact absurd (hw.1.mpr (hv.1.mp rfl)) (by decide)
  · exact absurd (hv.1.mpr (hw.1.mp rfl)) (by decide)
  · exact absurd (hv.2.mpr (hw.2.mp rfl)) (by decide)
  · exact absurd (hv.1.mpr (hw.1.mp rfl)) (by decide)
  · exact absurd (hw.2.mpr (hv.2.mp rfl)) (by decide)

/-! ## Spellings -/

private theorem marks_decimal_eq (byte : Std.U8) :
    number_spelling.NumberSpelling.marks_decimal byte =
      ok (decide (byte.val = 46 ∨ byte.val = 101 ∨ byte.val = 69)) := by
  unfold number_spelling.NumberSpelling.marks_decimal
  simp only [UScalar.eq_equiv]
  split_ifs with h h' <;> simp_all

private theorem starts_number_eq (byte : Std.U8) :
    number_spelling.NumberSpelling.starts_number byte =
      ok (decide (byte.val = 45 ∨ 48 ≤ byte.val ∧ byte.val ≤ 57)) := by
  unfold number_spelling.NumberSpelling.starts_number
  simp only [UScalar.eq_equiv, UScalar.le_equiv, ge_iff_le]
  split_ifs with h h' <;> simp_all

/-- The bytes of a spelling. -/
def bytes (spelling : Slice Std.U8) : List Nat := spelling.val.map (·.val)

private theorem scan_loop_spec (spelling : Slice Std.U8) :
    number_spelling.NumberSpelling.scan_loop spelling 0#usize ⦃ read =>
      (read = .Decimal ∧ MarksDecimal (bytes spelling)) ∨ (read = .Integer ∧ ¬MarksDecimal (bytes spelling)) ⦄ := by
  unfold number_spelling.NumberSpelling.scan_loop
  refine loop.spec_decr_nat (fun i : Usize => spelling.length - i.val)
    (fun i => ¬MarksDecimal ((bytes spelling).take i.val)) _ _ _ ?_ (by simp [MarksDecimal])
  intro i unseen
  unfold number_spelling.NumberSpelling.scan_loop.body
  by_cases h : i.val < spelling.val.length
  · have lt : i < Slice.len spelling := by scalar_tac
    simp only [lt, ite_true]
    apply WP.spec_bind (Slice.index_usize_spec spelling i h)
    intro byte hbyte
    rw [marks_decimal_eq]
    simp only [bind_ok, decide_eq_true_eq]
    have hlen : i.val < (bytes spelling).length := by simpa [bytes] using h
    have hget : (bytes spelling)[i.val] = byte.val := by simp [bytes, hbyte]
    split
    · rename_i hmark
      simp only [WP.spec_ok]
      exact Or.inl ⟨trivial, byte.val, hget ▸ List.getElem_mem hlen, hmark⟩
    · rename_i hmark
      step as ⟨next, hn⟩
      refine ⟨?_, by scalar_tac⟩
      rw [hn, List.take_succ_eq_append_getElem hlen, hget]
      rintro ⟨b, hb, hm⟩
      rcases List.mem_append.mp hb with old | last
      · exact unseen ⟨b, old, hm⟩
      · rw [List.mem_singleton.mp last] at hm
        exact hmark hm
  · have ge : ¬i < Slice.len spelling := by scalar_tac
    rw [List.take_of_length_le (by simpa [bytes] using Nat.le_of_not_lt h)] at unseen
    simp [ge, unseen]

/-- `scan` always returns, and tells an integer, a double and a text apart by the first byte and the marks. -/
theorem scan_refines (spelling : Slice Std.U8) :
    number_spelling.NumberSpelling.scan spelling ⦃ read =>
      (read = .Integer ↔ StartsNumber (bytes spelling) ∧ ¬MarksDecimal (bytes spelling)) ∧
      (read = .Decimal ↔ StartsNumber (bytes spelling) ∧ MarksDecimal (bytes spelling)) ∧
      (read = .Text ↔ ¬StartsNumber (bytes spelling)) ⦄ := by
  unfold number_spelling.NumberSpelling.scan
  by_cases h : spelling.val.length = 0
  · have hz : core.slice.Slice.is_empty spelling = ok true := by simp [core.slice.Slice.is_empty, h]
    have hempty : bytes spelling = [] := by simpa [bytes] using h
    have hstart : ¬StartsNumber (bytes spelling) := by simp [hempty, StartsNumber]
    simp only [hz, bind_ok, ite_true]
    simp [hstart]
  · have hz : core.slice.Slice.is_empty spelling = ok false := by simp [core.slice.Slice.is_empty, h]
    simp only [hz, bind_ok, Bool.false_eq_true, ite_false]
    apply WP.spec_bind (Slice.index_usize_spec spelling 0#usize (by scalar_tac))
    intro byte hbyte
    have hhead : (bytes spelling).head? = some byte.val := by
      rw [List.head?_eq_getElem?, List.getElem?_eq_getElem (by simpa [bytes] using Nat.pos_of_ne_zero h)]
      simp [bytes, hbyte]
    have hstart : StartsNumber (bytes spelling) ↔ byte.val = 45 ∨ 48 ≤ byte.val ∧ byte.val ≤ 57 := by
      simp [StartsNumber, hhead]
    rw [starts_number_eq]
    simp only [bind_ok]
    split
    · rename_i hs
      have hs' := hstart.mpr (of_decide_eq_true hs)
      apply WP.spec_mono (scan_loop_spec spelling)
      rintro read (⟨rfl, hm⟩ | ⟨rfl, hm⟩) <;> simp [hs', hm]
    · rename_i hs
      have hs' : ¬StartsNumber (bytes spelling) := fun h => hs (decide_eq_true (hstart.mp h))
      simp [hs']

/-! ## Negative controls of the contract, and the numbers that a simpler comparison gets wrong -/

private theorem same_integers {a b : Int} (ha : a < 2 ^ 63) (hb : b < 2 ^ 63) :
    Same (.integer a) (.integer b) ↔ a = b := by
  simp only [Same, value, held_integer ha, held_integer hb, finite_inj, ne_eq, reduceCtorEq, not_false_eq_true, and_true]

/-- `mutantSpellingCounts`: the integer `2` and the double `2.0` are the same number. -/
theorem refutes_mutant_spelling_counts : Same (.integer 2) (.double 0x4000000000000000) := by
  have hu : units (1024 * 2 ^ 52) = 2 * one :=
    (split_iff (units_split (e := 1024) (f := 0) (k := 51) (by decide) (by decide) (by decide))).mpr (by decide)
  have hv : value (.double 0x4000000000000000) = .finite ((2 : Int) * one) := by
    rw [value, ofBits, show 0x4000000000000000 % 2 ^ 63 = 1024 * 2 ^ 52 by decide, hu]
    rfl
  refine ⟨?_, by rintro ⟨⟩⟩
  rw [hv]
  rfl

/-- `mutantQuotesDoNotCount`: no number equals a text. -/
theorem refutes_mutant_quotes_do_not_count (n : Number) :
    ¬Decides (some n) none .equal ∧ ¬Decides none (some n) .equal := by
  simp [Decides]

/-- Comparing two integers as doubles would make these one number, since no double tells them apart. -/
theorem refutes_mutant_integers_as_doubles : ¬Same (.integer 9007199254740993) (.integer 9007199254740992) := by
  rw [same_integers (by decide) (by decide)]
  decide

end DeploySetting.NumberProofs
