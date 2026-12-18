-- SPDX-License-Identifier: Apache-2.0
import Complexity.Funs

open Aeneas Aeneas.Std Result

namespace complexity_domain

private theorem val_le_of_not_gt {x y : U32} (h : ¬ x > y) : x.val ≤ y.val :=
  Nat.not_lt.mp fun lt => h ((UScalar.lt_equiv y x).mpr lt)

private theorem val_le_of_not_lt {x y : U32} (h : ¬ x < y) : y.val ≤ x.val :=
  Nat.not_lt.mp fun lt => h ((UScalar.lt_equiv x y).mpr lt)

private theorem val_lt_of_not_le {x y : U32} (h : ¬ x ≤ y) : y.val < x.val :=
  Nat.not_le.mp fun le => h ((UScalar.le_equiv x y).mpr le)

private theorem not_gt_of_val_le {x y : U32} (h : x.val ≤ y.val) : ¬ x > y :=
  fun gt => Nat.not_lt.mpr h ((UScalar.lt_equiv y x).mp gt)

private theorem not_le_of_val_lt {x y : U32} (h : y.val < x.val) : ¬ x ≤ y :=
  fun le => Nat.not_le.mpr h ((UScalar.le_equiv x y).mp le)

private theorem not_lt_self (x : U32) : ¬ x < x :=
  fun lt => Nat.lt_irrefl x.val ((UScalar.lt_equiv x x).mp lt)

theorem limit_cyclomatic : limit Metric.Cyclomatic = ok CYCLOMATIC_LIMIT := rfl

theorem limit_cognitive : limit Metric.Cognitive = ok COGNITIVE_LIMIT := rfl

/-- A row the base lock does not have is rejected, whatever the function scores. -/
theorem new_row (n l cap : U32) (a : Bool) :
    judge ⟨n, l, none, some cap, a⟩ = ok Verdict.NewRow := by
  simp only [judge]

/-- A row above the base row is rejected, whatever the function scores. -/
theorem raised_row (n l base cap : U32) (a : Bool) (h : cap > base) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.RaisedRow := by
  simp only [judge, if_pos h]

theorem overflow (n l : U32) (b : Option U32) (a : Bool) (h : n > l) :
    judge ⟨n, l, b, none, a⟩ = ok Verdict.Overflow := by
  simp only [judge, if_pos h]

theorem stale (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (h : n ≤ l) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.Stale := by
  simp only [judge, if_neg kept, if_pos h]

/-- A locked name over its limit rejects a second definition with that name. -/
theorem shared_row (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (over : ¬ n ≤ l)
    (twin : a = true) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.SharedRow := by
  simp only [judge, if_neg kept, if_neg over, if_pos twin]

theorem clean_unlocked (n l : U32) (b : Option U32) (a : Bool) (h : n.val ≤ l.val) :
    judge ⟨n, l, b, none, a⟩ = ok Verdict.Clean := by
  simp only [judge, if_neg (not_gt_of_val_le h)]

theorem clean_exact (n l base : U32) (over : l.val < n.val) (within : n.val ≤ base.val) :
    judge ⟨n, l, some base, some n, false⟩ = ok Verdict.Clean := by
  have kept : ¬ n > base := not_gt_of_val_le within
  have locked : ¬ n ≤ l := not_le_of_val_lt over
  have single : ¬ (false = true) := fun h => Bool.noConfusion h
  simp only [judge, if_neg kept, if_neg locked, if_neg single, if_neg (not_lt_self n)]

theorem growth (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (over : ¬ n ≤ l)
    (single : ¬ a = true) (h : n > cap) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.Growth := by
  simp only [judge, if_neg kept, if_neg over, if_neg single, if_pos h]

theorem tighten (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (over : ¬ n ≤ l)
    (single : ¬ a = true) (within : ¬ n > cap) (h : n < cap) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.Tighten := by
  simp only [judge, if_neg kept, if_neg over, if_neg single, if_neg within, if_pos h]

/-- Safety: `Clean` means an unlocked score within its limit, or an exact row over the limit
that is no larger than the base row, for a name with a single definition. -/
theorem clean_sound (f : FuncFacts) (h : judge f = ok Verdict.Clean) :
    (f.cand_cap = none ∧ f.score.val ≤ f.limit.val) ∨
    (∃ cap base, f.cand_cap = some cap ∧ f.base_cap = some base ∧ f.limit.val < f.score.val ∧
      f.score.val = cap.val ∧ cap.val ≤ base.val ∧ f.shared = false) := by
  obtain ⟨n, l, b, c, a⟩ := f
  cases c with
  | none =>
    by_cases over : n > l
    · rw [overflow n l b a over] at h
      cases Result.ok_injective h
    · exact Or.inl ⟨rfl, val_le_of_not_gt over⟩
  | some cap =>
    cases b with
    | none =>
      rw [new_row n l cap a] at h
      cases Result.ok_injective h
    | some base =>
      by_cases raised : cap > base
      · rw [raised_row n l base cap a raised] at h
        cases Result.ok_injective h
      by_cases bounded : n ≤ l
      · rw [stale n l base cap a raised bounded] at h
        cases Result.ok_injective h
      by_cases twin : a = true
      · rw [shared_row n l base cap a raised bounded twin] at h
        cases Result.ok_injective h
      by_cases grown : n > cap
      · rw [growth n l base cap a raised bounded twin grown] at h
        cases Result.ok_injective h
      by_cases loose : n < cap
      · rw [tighten n l base cap a raised bounded twin grown loose] at h
        cases Result.ok_injective h
      have unchanged : a = false := by
        cases a with
        | false => rfl
        | true => exact absurd rfl twin
      exact Or.inr ⟨cap, base, rfl, rfl, val_lt_of_not_le bounded,
        Nat.le_antisymm (val_le_of_not_gt grown) (val_le_of_not_lt loose),
        val_le_of_not_gt raised, unchanged⟩

/-- Debt never grows: a `Clean` row is no larger than the base row. -/
theorem clean_debt (f : FuncFacts) (h : judge f = ok Verdict.Clean) (cap : U32)
    (row : f.cand_cap = some cap) : ∃ base, f.base_cap = some base ∧ cap.val ≤ base.val := by
  rcases clean_sound f h with ⟨unlocked, _⟩ | ⟨cap', base, locked, based, _, _, le, _⟩
  · rw [row] at unlocked
    cases unlocked
  · rw [row] at locked
    cases locked
    exact ⟨base, based, le⟩

/-- A locked name never passes with a second definition. -/
theorem clean_single (f : FuncFacts) (h : judge f = ok Verdict.Clean) (cap : U32)
    (row : f.cand_cap = some cap) : f.shared = false := by
  rcases clean_sound f h with ⟨unlocked, _⟩ | ⟨_, _, _, _, _, _, _, single⟩
  · rw [row] at unlocked
    cases unlocked
  · exact single

/-- A `Clean` row records the exact score of a function that is still over its limit. -/
theorem clean_row_exact (f : FuncFacts) (h : judge f = ok Verdict.Clean) (cap : U32)
    (row : f.cand_cap = some cap) : f.score.val = cap.val ∧ f.limit.val < f.score.val := by
  rcases clean_sound f h with ⟨unlocked, _⟩ | ⟨cap', _, locked, _, over, same, _, _⟩
  · rw [row] at unlocked
    cases unlocked
  · rw [row] at locked
    cases locked
    exact ⟨same, over⟩

theorem measurement_same (v : U32) : measurement v v = ok Measurement.Same := by
  have not_gt : ¬ v > v := not_lt_self v
  simp only [measurement, if_neg not_gt, if_neg (not_lt_self v)]

theorem measurement_raised (b c : U32) (h : c > b) : measurement b c = ok Measurement.Raised := by
  simp only [measurement, if_pos h]

/-- Under a newer measurement, a name the base lock does not hold still overflows above the limit. -/
theorem raised_overflow (s l : U32) (c : Option U32) (a : Bool) (h : s > l) :
    judge_raised ⟨s, l, none, c, a⟩ = ok Verdict.Overflow := by
  simp only [judge_raised, if_pos h]

theorem raised_shared (s l base : U32) (c : Option U32) (a : Bool) (over : ¬ s ≤ l) (twin : a = true) :
    judge_raised ⟨s, l, some base, c, a⟩ = ok Verdict.SharedRow := by
  simp only [judge_raised, if_neg over, if_pos twin]

/-- Under a newer measurement, growth above the base row still fails, whatever the scanned row says. -/
theorem raised_growth (s l base : U32) (c : Option U32) (a : Bool) (over : ¬ s ≤ l) (single : ¬ a = true)
    (h : s > base) :
    judge_raised ⟨s, l, some base, c, a⟩ = ok Verdict.Growth := by
  simp only [judge_raised, if_neg over, if_neg single, if_pos h]

/-- Safety under a newer measurement: `Clean` means a score within the limit, or a score no higher than
the base row for a name with a single definition. The scanned row is never consulted. -/
theorem raised_clean_bounded (f : FuncFacts) (h : judge_raised f = ok Verdict.Clean) :
    f.score.val ≤ f.limit.val ∨ (∃ base, f.base_cap = some base ∧ f.score.val ≤ base.val ∧ f.shared = false) := by
  obtain ⟨s, l, b, c, a⟩ := f
  cases b with
  | none =>
    by_cases over : s > l
    · rw [raised_overflow s l c a over] at h
      cases Result.ok_injective h
    · exact Or.inl (val_le_of_not_gt over)
  | some base =>
    by_cases within : s ≤ l
    · exact Or.inl ((UScalar.le_equiv s l).mp within)
    by_cases twin : a = true
    · rw [raised_shared s l base c a within twin] at h
      cases Result.ok_injective h
    by_cases grown : s > base
    · rw [raised_growth s l base c a within twin grown] at h
      cases Result.ok_injective h
    have single : a = false := by
      cases a with
      | false => rfl
      | true => exact absurd rfl twin
    exact Or.inr ⟨base, rfl, val_le_of_not_gt grown, single⟩

end complexity_domain
