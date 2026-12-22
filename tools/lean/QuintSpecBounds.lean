-- SPDX-License-Identifier: Apache-2.0
-- Translates `safe` of tools/xtask/specs/quint_spec_bounds.qnt.
import QuintSpecBounds.Funs

open Aeneas Aeneas.Std Result
namespace quint_spec_bounds_domain

/-- The most lines a spec with this row may have. -/
def limitOf : Option U32 → Nat
  | none => 600
  | some cap => cap.val

/-- The verdicts with which the check may exit 0. -/
def Green (v : Verdict) : Prop := v = .Inherited ∨ v = .Listed ∨ v = .Within

theorem passes_iff (v : Verdict) : passes v = ok true ↔ Green v := by
  cases v <;> simp [passes, Green]

/-- `listedNeverGrows`, `capsNeverRise` and `rowsAreTight` for one row. -/
def GoodRow (lines cap : U32) (base : Base) : Prop :=
  600 < lines.val ∧ cap.val % 50 = 0 ∧ cap.val < lines.val + 50 ∧
    base ≠ .Absent ∧ ∀ l b, base = .Present l b →
      lines.val ≤ l.val ∧ ∃ c, b = some c ∧ cap.val ≤ c.val

theorem is_multiple_spec (cap : U32) :
    core.num.U32.is_multiple_of cap STEP ⦃ b => b = true ↔ cap.val % 50 = 0 ⦄ := by
  have hs : STEP.val = 50 := by simp [STEP]
  simp [core.num.U32.is_multiple_of, UScalar.is_multiple_of, hs]

theorem row_verdict_spec (lines cap : U32) (base : Base) :
    row_verdict lines cap base ⦃ v => (v = .Listed ∧ GoodRow lines cap base) ∨ ¬ Green v ⦄ := by
  have hc : CEILING.val = 600 := by simp [CEILING]
  have hs : STEP.val = 50 := by simp [STEP]
  unfold row_verdict GoodRow Green
  split
  · simp
  · step with is_multiple_spec as ⟨m, hm⟩
    split
    · split
      · simp
      · split
        · split
          · step as ⟨d, hd⟩
            split <;> simp_all; scalar_tac
          · simp_all; scalar_tac
        · simp
        · split
          · simp
          · split
            · simp
            · split
              · simp
              · split
                · step as ⟨d, hd⟩
                  split <;> simp_all; scalar_tac
                · simp_all; scalar_tac
    · simp

/-- `overflowNeverGrows` for one spec: the base had the same limit and no fewer lines. -/
def InheritedFrom (size : SpecSize) : Prop :=
  ∃ l c, size.base = .Present l c ∧ size.lines.val ≤ l.val ∧ limitOf size.cap = limitOf c

theorem limit_spec (cap : Option U32) : limit cap ⦃ l => l.val = limitOf cap ⦄ := by
  cases cap <;> simp [limit, limitOf, CEILING]

theorem is_inherited_spec (size : SpecSize) :
    is_inherited size ⦃ b => b = true → InheritedFrom size ⦄ := by
  obtain ⟨lines, cap, base⟩ := size
  cases base with
  | Unknown => simp [is_inherited]
  | Absent => simp [is_inherited]
  | Present l c =>
    simp only [is_inherited, InheritedFrom]
    step with limit_spec as ⟨i, hi⟩
    split
    · split
      · step with limit_spec as ⟨j, hj⟩
        intro h
        exact ⟨l, c, rfl, by scalar_tac, by simp_all⟩
      · simp
    · simp

/-- A verdict that lets the check pass excuses an overflow only when the spec has not grown, and
    accepts a row only when the base had it with the same or a higher cap and no fewer lines. -/
theorem green_spec (size : SpecSize) :
    verdict size ⦃ v => Green v →
      (limitOf size.cap < size.lines.val → InheritedFrom size) ∧
      (∀ cap, size.cap = some cap → GoodRow size.lines cap size.base) ⦄ := by
  obtain ⟨lines, cap, base⟩ := size
  cases cap with
  | none =>
    simp only [verdict, bind_ok]
    step with limit_spec as ⟨i, hi⟩
    split
    · step with is_inherited_spec as ⟨b, hb⟩
      split <;> simp_all [Green]
    · simp_all [Green]
  | some cap =>
    simp only [verdict]
    step with row_verdict_spec as ⟨v, hv⟩
    cases v <;> simp_all [Green]
    step with limit_spec as ⟨i, hi⟩
    split
    · step with is_inherited_spec as ⟨b, hb⟩
      split <;> simp_all
    · simp_all

/-- `noUncheckedSplit`. -/
theorem is_unchecked_split_iff (listed_shrank spec_added : Bool) :
    is_unchecked_split listed_shrank spec_added = ok true ↔
      listed_shrank = true ∧ spec_added = true := by
  cases listed_shrank <;> cases spec_added <;> simp [is_unchecked_split]

end quint_spec_bounds_domain
