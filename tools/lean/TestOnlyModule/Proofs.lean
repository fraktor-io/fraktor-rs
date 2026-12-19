-- SPDX-License-Identifier: Apache-2.0
import TestOnlyModule.Decision
import TestOnlyModule.Spec

/-! Source: tools/syn-check/specs/test_only_module.qnt, observe and invariant. -/

namespace TestOnlyModule

/-- A file is exempt exactly when some declaration loads it and every one is under `cfg(test)`. -/
theorem exemptIff (gated : List Bool) :
    testOnly gated = true ↔ gated ≠ [] ∧ ∀ b ∈ gated, b = true := by
  cases gated <;> simp [testOnly]

theorem undeclaredChecked : testOnly [] = false := rfl

/-- One declaration outside `cfg(test)` puts the file in the build without tests (#1780). -/
theorem ungatedChecked (gated : List Bool) (h : false ∈ gated) : testOnly gated = false := by
  cases hv : testOnly gated
  · rfl
  · exact absurd ((exemptIff gated).mp hv |>.2 false h) Bool.false_ne_true

/-- The verdict does not depend on which declaration is found first (#1780). -/
theorem orderIndependent (gated other : List Bool) (h : gated.Perm other) :
    testOnly gated = testOnly other := by
  have hnil : gated.isEmpty = other.isEmpty := by
    cases gated <;> cases other <;> simp_all
  have hall : gated.all id = other.all id := by
    rw [Bool.eq_iff_iff]
    simp [List.all_eq_true, h.mem_iff]
  simp [testOnly, hnil, hall]

open Aeneas Aeneas.Std Result test_only_module_domain

theorem loopMatches (gated : Slice Bool) :
    ∀ (n : Nat) (i : Usize) (all : Bool), gated.length - i.val = n →
      test_only_loop gated i all ⦃ r =>
        (r = true ↔ all = true ∧ ∀ j, i.val ≤ j → (h : j < gated.length) →
          gated.val[j] = true) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i all hn
    rw [test_only_loop]
    have hnot : ¬ (i < Slice.len gated) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h
      exact ⟨h, fun j hj hlt => by scalar_tac⟩
    · intro h
      exact h.1
  | succ k ih =>
    intro i all hn
    rw [test_only_loop]
    have hlt : i < Slice.len gated := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ b, hb ⟩
    cases b with
    | true =>
      simp only [↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 all (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨hprev, rest⟩
        refine ⟨hprev, fun j hji hjl => ?_⟩
        rcases Nat.lt_or_ge i.val j with hgt | hle
        · exact rest j (by scalar_tac) hjl
        · have hji' : j = i.val := Nat.le_antisymm hle hji
          subst hji'
          exact hb.symm
      · rintro ⟨hprev, hall⟩
        exact ⟨hprev, fun j hji hjl => hall j (by scalar_tac) hjl⟩
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 false (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      simp only [Bool.false_eq_true, false_and, false_iff]
      rintro ⟨_, hall⟩
      have hi := hall i.val (le_refl _) (by scalar_tac)
      rw [← hb] at hi
      exact Bool.false_ne_true hi

/-- The extracted `test_only` computes `testOnly` on the declarations it is given. -/
theorem testOnlyRefines (gated : Slice Bool) :
    test_only gated ⦃ r => r = testOnly gated.val ⦄ := by
  unfold test_only
  dsimp only
  split
  · rename_i hlen
    have hnil : gated.val = [] := List.eq_nil_of_length_eq_zero (by scalar_tac)
    simp [WP.spec_ok, testOnly, hnil]
  · rename_i hlen
    have hne : gated.val ≠ [] := by
      intro h
      apply hlen
      apply UScalar.eq_of_val_eq
      simp [h]
    refine WP.spec_mono (loopMatches gated _ 0#usize true rfl) ?_
    intro r hr
    apply Bool.eq_iff_iff.mpr
    rw [hr, exemptIff]
    constructor
    · rintro ⟨_, hall⟩
      refine ⟨hne, fun b hb => ?_⟩
      obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hb
      exact hall j (by simp) hj
    · rintro ⟨_, hall⟩
      exact ⟨rfl, fun j _ hj => hall _ (List.getElem_mem hj)⟩

end TestOnlyModule
