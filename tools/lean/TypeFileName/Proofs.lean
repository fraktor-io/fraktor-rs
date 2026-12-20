-- SPDX-License-Identifier: Apache-2.0
import TypeFileName.Funs
import TypeFileName.Spec

/-! Source: tools/syn-check/specs/type_file_name.qnt, inspect and invariant.
    The spelling pairs in namesTest exercise the case conversion through the CLI. -/

namespace TypeFileName

variable (full leaf visibility severity : String) (extra : Bool)

theorem publicAcceptedIffFull :
    (inspect full leaf "pub" extra severity).wrongName = false ↔ leaf = full := by
  simp [inspect, wrongName]

theorem shortenedRejected (short : String) (different : short ≠ full) :
    (inspect full short "pub" extra severity).wrongName = true := by
  simp [inspect, wrongName, different]

theorem restrictedSkipped (restricted : visibility ≠ "pub") :
    (inspect full leaf visibility extra severity).wrongName = false ∧
    (inspect full leaf visibility extra severity).multiple = false := by
  simp [inspect, wrongName, restricted]

theorem secondNameIndependent :
    (inspect full leaf visibility extra severity).wrongExtra = true ↔ extra = true ∧ leaf ≠ "extra.rs" := by
  simp [inspect, wrongName]

theorem multipleIndependent :
    (inspect full leaf visibility extra severity).multiple = true ↔ visibility = "pub" ∧ extra = true := by
  simp [inspect]

theorem warningStatus :
    (inspect full leaf visibility extra "warn").status = 0 ↔
      (inspect full leaf visibility extra "warn").multiple = false := by
  simp [inspect]

theorem errorStatus :
    (inspect full leaf visibility extra "error").status = 1 ↔
      (inspect full leaf visibility extra "error").multiple = true ∨
        (inspect full leaf visibility extra "error").wrongName = true ∨
        (inspect full leaf visibility extra "error").wrongExtra = true := by
  by_cases hvis : visibility = "pub" <;> by_cases hextra : extra = true <;>
    by_cases hfull : leaf = full <;> by_cases hfile : leaf = "extra.rs" <;>
    simp [inspect, wrongName, hvis, hextra, hfull, hfile]

theorem journalPort :
    (inspect "journal_port.rs" "port.rs" "pub" false "warn").wrongName = true := by
  decide

open Aeneas Aeneas.Std Result type_file_name_domain

theorem loopMatches (leaf full : Slice U8) (hlen : leaf.length = full.length) :
    ∀ (n : Nat) (i : Usize) (mismatch : Bool), leaf.length - i.val = n →
      wrong_name_loop leaf full i mismatch ⦃ r =>
        (r = false ↔ mismatch = false ∧ ∀ j, i.val ≤ j → (h : j < leaf.length) →
          leaf.val[j] = full.val[j]'(by scalar_tac)) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i mismatch hn
    rw [wrong_name_loop]
    have hnot : ¬ (i < Slice.len leaf) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h
      exact ⟨h, fun j hj hlt => by scalar_tac⟩
    · intro h
      exact h.1
  | succ k ih =>
    intro i mismatch hn
    rw [wrong_name_loop]
    have hlt : i < Slice.len leaf := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    step as ⟨ y, hy ⟩
    by_cases heq : x = y
    · have hb : (x != y) = false := by simp [heq]
      simp only [hb, Bool.false_eq_true, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 mismatch (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨hprev, rest⟩
        refine ⟨hprev, fun j hji hjl => ?_⟩
        rcases Nat.lt_or_ge i.val j with hgt | hle
        · exact rest j (by scalar_tac) hjl
        · have hji' : j = i.val := Nat.le_antisymm hle hji
          subst hji'
          rw [← hx, ← hy, heq]
      · rintro ⟨hprev, hall⟩
        exact ⟨hprev, fun j hji hjl => hall j (by scalar_tac) hjl⟩
    · have hb : (x != y) = true := by simp [heq]
      simp only [hb, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 true (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      simp only [Bool.true_eq_false, false_and, false_iff]
      rintro ⟨_, hall⟩
      apply heq
      rw [hx, hy]
      exact hall i.val (le_refl _) (by scalar_tac)

theorem wrongNameRefines (leaf full : Slice U8) :
    wrong_name leaf full ⦃ r => (r = false ↔ leaf.val = full.val) ⦄ := by
  unfold wrong_name
  dsimp only
  split
  · rename_i hlen
    have hl : leaf.length = full.length := by scalar_tac
    refine WP.spec_mono (loopMatches leaf full hl _ 0#usize false rfl) ?_
    intro r hr
    rw [hr]
    constructor
    · rintro ⟨_, hall⟩
      apply List.ext_getElem (by simpa using hl)
      intro j h1 h2
      exact hall j (by simp) h1
    · intro heq
      refine ⟨rfl, fun j _ hj => ?_⟩
      exact List.getElem_of_eq heq hj
  · rename_i hlen
    simp only [WP.spec_ok, Bool.true_eq_false, false_iff]
    intro heq
    apply hlen
    apply UScalar.eq_of_val_eq
    simp [heq]

theorem publicComparison (leaf full : Slice U8) :
    wrong_name leaf full ⦃ r => r = wrongName full.val leaf.val ⦄ := by
  refine WP.spec_mono (wrongNameRefines leaf full) ?_
  intro r hr
  cases r <;> simp_all [wrongName]

theorem classifyClean (severity : type_file_name_domain.Severity) :
    type_file_name_domain.classify false severity = ok type_file_name_domain.Finding.Clean := by
  simp [type_file_name_domain.classify]

theorem classifyWarn :
    type_file_name_domain.classify true type_file_name_domain.Severity.Warn =
      ok type_file_name_domain.Finding.Warning := by
  simp [type_file_name_domain.classify]

theorem classifyExact (wrong : Bool) (severity : type_file_name_domain.Severity) :
    type_file_name_domain.classify wrong severity = ok type_file_name_domain.Finding.Error ↔
      wrong = true ∧ severity = type_file_name_domain.Severity.Error := by
  cases wrong with
  | false => simp [type_file_name_domain.classify]
  | true => cases severity <;> simp [type_file_name_domain.classify]

end TypeFileName
