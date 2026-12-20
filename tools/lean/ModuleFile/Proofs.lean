-- SPDX-License-Identifier: Apache-2.0
import ModuleFile.Decision
import ModuleFile.Spec

/-! Source: tools/module-file-domain/specs/module_file.qnt, observe and invariant. -/

namespace ModuleFile

/-- A `#[path]` is read from the directory of the file it is in, however that file is loaded. -/
theorem pathReadsOwnDir (loadedByName : Bool) : readsOwnDir loadedByName true = true := by
  simp [readsOwnDir]

/-- A file loaded by `#[path]` reads its `mod leaf;` items from its own directory (#1808). -/
theorem pathLoadedReadsOwnDir (hasPath : Bool) : readsOwnDir false hasPath = true := by
  cases hasPath <;> simp [readsOwnDir]

/-- Only a file loaded by its name, without a `#[path]` on the item, reads from the directory named
    after it. -/
theorem namedSubdirIff (loadedByName hasPath : Bool) :
    readsOwnDir loadedByName hasPath = false ↔ loadedByName = true ∧ hasPath = false := by
  cases loadedByName <;> cases hasPath <;> simp [readsOwnDir]

open Aeneas Aeneas.Std Result module_file_domain

/-- The extracted `reads_own_dir` computes `readsOwnDir`. -/
theorem readsOwnDirRefines (loadedByName hasPath : Bool) :
    reads_own_dir loadedByName hasPath ⦃ r => r = readsOwnDir loadedByName hasPath ⦄ := by
  unfold reads_own_dir
  cases hasPath <;> cases loadedByName <;> simp [readsOwnDir, WP.spec_ok]


/-- A file is test-only exactly when it is not a crate root, some `mod` item loads it, and every one
    is under `cfg(test)`. -/
theorem exemptIff (crateRoot : Bool) (gated : List Bool) :
    testOnly crateRoot gated = true ↔ crateRoot = false ∧ gated ≠ [] ∧ ∀ b ∈ gated, b = true := by
  cases crateRoot <;> cases gated <;> simp [testOnly]

/-- A crate root is checked, whatever declares it (#1808). -/
theorem crateRootChecked (gated : List Bool) : testOnly true gated = false := by
  simp [testOnly]

/-- One declaration outside `cfg(test)` puts the file in the build without tests. -/
theorem ungatedChecked (crateRoot : Bool) (gated : List Bool) (h : false ∈ gated) :
    testOnly crateRoot gated = false := by
  cases hv : testOnly crateRoot gated
  · rfl
  · exact absurd ((exemptIff crateRoot gated).mp hv |>.2.2 false h) Bool.false_ne_true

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
theorem testOnlyRefines (crateRoot : Bool) (gated : Slice Bool) :
    test_only crateRoot gated ⦃ r => r = testOnly crateRoot gated.val ⦄ := by
  unfold test_only
  dsimp only
  cases crateRoot
  · simp only [Bool.false_eq_true, ↓reduceIte]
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
        refine ⟨rfl, hne, fun b hb => ?_⟩
        obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hb
        exact hall j (by simp) hj
      · rintro ⟨_, _, hall⟩
        exact ⟨rfl, fun j _ hj => hall _ (List.getElem_mem hj)⟩
  · simp [WP.spec_ok, testOnly]

end ModuleFile
