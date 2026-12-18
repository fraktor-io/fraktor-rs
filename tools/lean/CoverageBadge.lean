-- SPDX-License-Identifier: Apache-2.0
import CoverageBadge.Funs

open Aeneas Aeneas.Std Result coverage_badge_domain

namespace CoverageBadgeSpec

/-- `scaled / total` rounded half up, the arithmetic `tenths` performs. -/
def roundHalfUp (scaled total : Nat) : Nat :=
  if total - scaled % total ≤ scaled % total then scaled / total + 1 else scaled / total

/-- The color tier of a rounded percentage in tenths. -/
def tier (rounded : Nat) : Color :=
  if 900 ≤ rounded then Color.BrightGreen
  else if 800 ≤ rounded then Color.Green
  else if 700 ≤ rounded then Color.YellowGreen
  else if 600 ≤ rounded then Color.Yellow
  else if 500 ≤ rounded then Color.Orange
  else Color.Red

/-- Tier order, lowest first. -/
def rank : Color → Nat
  | Color.Red => 0
  | Color.Orange => 1
  | Color.Yellow => 2
  | Color.YellowGreen => 3
  | Color.Green => 4
  | Color.BrightGreen => 5

theorem roundHalfUp_le_full (covered total : Nat) (pos : 0 < total) (hle : covered ≤ total) :
    roundHalfUp (covered * 1000) total ≤ 1000 := by
  have divide : (covered * 1000) % total + total * ((covered * 1000) / total) = covered * 1000 :=
    Nat.mod_add_div (covered * 1000) total
  have below : (covered * 1000) % total < total := Nat.mod_lt _ pos
  have bounded : covered * 1000 ≤ total * 1000 := Nat.mul_le_mul hle (Nat.le_refl 1000)
  have quotient_le : (covered * 1000) / total ≤ 1000 := Nat.div_le_of_le_mul bounded
  unfold roundHalfUp
  generalize (covered * 1000) / total = q at *
  generalize (covered * 1000) % total = r at *
  by_cases up : total - r ≤ r
  · simp only [up, ↓reduceIte]
    by_cases full : q = 1000
    · exfalso
      subst full
      agrind
    · agrind
  · simp only [up, ↓reduceIte]
    exact quotient_le

theorem tier_monotone (a b : Nat) (h : a ≤ b) : rank (tier a) ≤ rank (tier b) := by
  unfold tier
  split_ifs <;> simp only [rank] <;> agrind

theorem tier_boundaries :
    tier 499 = Color.Red ∧ tier 500 = Color.Orange ∧ tier 599 = Color.Orange ∧
    tier 600 = Color.Yellow ∧ tier 699 = Color.Yellow ∧ tier 700 = Color.YellowGreen ∧
    tier 799 = Color.YellowGreen ∧ tier 800 = Color.Green ∧ tier 899 = Color.Green ∧
    tier 900 = Color.BrightGreen ∧ tier 1000 = Color.BrightGreen := by
  simp [tier]

end CoverageBadgeSpec

namespace CoverageBadge

open CoverageBadgeSpec

theorem no_lines (covered : Std.U64) :
    tenths covered 0#u64 = ok (core.result.Result.Err Rejection.NoLines) := by
  simp [tenths]

theorem nonzero_of_pos (total : Std.U64) (pos : 0 < total.val) : total ≠ 0#u64 := by
  intro zero
  subst zero
  simp at pos

theorem covered_exceeds_total (covered total : Std.U64) (pos : 0 < total.val)
    (over : total.val < covered.val) :
    tenths covered total = ok (core.result.Result.Err Rejection.CoveredExceedsTotal) := by
  have nonzero := nonzero_of_pos total pos
  have exceeds : covered > total := (UScalar.lt_equiv total covered).mpr over
  simp only [tenths, nonzero, exceeds, ↓reduceIte]

theorem too_many_lines (covered total : Std.U64) (pos : 0 < total.val)
    (hle : covered.val ≤ total.val) (cap : 1000000000000000 < total.val) :
    tenths covered total = ok (core.result.Result.Err Rejection.TooManyLines) := by
  have nonzero := nonzero_of_pos total pos
  have within : ¬ covered > total := by scalar_tac
  have large : total > MAX_LINES := by unfold MAX_LINES; scalar_tac
  simp only [tenths, nonzero, within, large, ↓reduceIte]

theorem ok_implies_ratio (covered total v : Std.U64)
    (h : tenths covered total = ok (core.result.Result.Ok v)) :
    0 < total.val ∧ covered.val ≤ total.val ∧ total.val ≤ 1000000000000000 := by
  by_cases zero : total.val = 0
  · have z : (0#u64).val = 0 := by rfl
    have eq : total = 0#u64 := UScalar.eq_of_val_eq (zero.trans z.symm)
    rw [eq, no_lines] at h
    simp at h
  · have pos : 0 < total.val := Nat.pos_of_ne_zero zero
    by_cases over : total.val < covered.val
    · rw [covered_exceeds_total covered total pos over] at h
      simp at h
    · have hle : covered.val ≤ total.val := Nat.le_of_not_lt over
      by_cases large : 1000000000000000 < total.val
      · rw [too_many_lines covered total pos hle large] at h
        simp at h
      · exact ⟨pos, hle, Nat.le_of_not_lt large⟩

theorem tenths_rounds_half_up (covered total : Std.U64) (pos : 0 < total.val)
    (hle : covered.val ≤ total.val) (cap : total.val ≤ 1000000000000000) :
    tenths covered total ⦃ out =>
      ∃ v, out = core.result.Result.Ok v ∧ v.val = roundHalfUp (covered.val * 1000) total.val ⦄ := by
  have nonzero := nonzero_of_pos total pos
  have within : ¬ covered > total := by scalar_tac
  have fits : ¬ total > MAX_LINES := by unfold MAX_LINES; scalar_tac
  have h1000 : (1000#u64).val = 1000 := by rfl
  have hone : (1#u64).val = 1 := by rfl
  unfold tenths
  simp only [nonzero, within, fits, ↓reduceIte]
  step as ⟨scaled, hscaled⟩
  step as ⟨quotient, hquotient⟩
  have qle : quotient.val ≤ scaled.val := by rw [hquotient]; exact Nat.div_le_self _ _
  step as ⟨remainder, hremainder⟩
  have rlt : remainder.val < total.val := by rw [hremainder]; exact Nat.mod_lt _ pos
  step as ⟨gap, hgap⟩
  split
  · rename_i up
    have hup : gap.val ≤ remainder.val := (UScalar.le_equiv gap remainder).mp up
    have cond : total.val - (covered.val * 1000) % total.val ≤ (covered.val * 1000) % total.val := by
      agrind
    step as ⟨next, hnext⟩
    try simp only [WP.spec_ok]
    refine ⟨next, rfl, ?_⟩
    simp only [roundHalfUp, cond, ↓reduceIte]
    agrind
  · rename_i down
    have hdown : ¬ gap.val ≤ remainder.val := fun le => down ((UScalar.le_equiv gap remainder).mpr le)
    have cond : ¬ total.val - (covered.val * 1000) % total.val ≤ (covered.val * 1000) % total.val := by
      agrind
    simp only [WP.spec_ok]
    refine ⟨quotient, rfl, ?_⟩
    simp only [roundHalfUp, cond, ↓reduceIte]
    agrind

theorem tenths_le_full (covered total : Std.U64) (pos : 0 < total.val)
    (hle : covered.val ≤ total.val) (cap : total.val ≤ 1000000000000000) :
    tenths covered total ⦃ out => ∃ v, out = core.result.Result.Ok v ∧ v.val ≤ 1000 ⦄ := by
  apply WP.spec_mono (tenths_rounds_half_up covered total pos hle cap)
  rintro out ⟨v, hout, hv⟩
  refine ⟨v, hout, ?_⟩
  rw [hv]
  exact roundHalfUp_le_full covered.val total.val pos hle

theorem color_is_tier (rounded : Std.U64) : color rounded = ok (tier rounded.val) := by
  unfold color tier
  split_ifs <;> first | rfl | (exfalso; scalar_tac)

theorem color_monotone (a b : Std.U64) (h : a.val ≤ b.val) :
    ∃ ca cb, color a = ok ca ∧ color b = ok cb ∧ rank ca ≤ rank cb :=
  ⟨tier a.val, tier b.val, color_is_tier a, color_is_tier b, tier_monotone a.val b.val h⟩

end CoverageBadge
