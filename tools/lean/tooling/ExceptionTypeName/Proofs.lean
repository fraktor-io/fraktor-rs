-- SPDX-License-Identifier: Apache-2.0
import ExceptionTypeName.Funs
import ExceptionTypeName.Spec

/-! Source: tools/syn-check/notes/exception-type-name.md (#3038): a type name that ends in
    `Exception` is renamed to `<Stem>Error`.
    The verdict is a stateless pure decision with no state transitions, ordering, or
    concurrency (Quint/MBT do not apply).

    Outline: the loop holds its flag exactly when the bytes from `stem_len` on equal the
    suffix, so the verdict is a statement about `List.drop`, and a list ends in a suffix
    exactly when dropping all but the suffix's length leaves that suffix. -/

namespace ExceptionTypeName

open Aeneas Aeneas.Std Result exception_type_name_domain

/-- The byte values of a name. -/
def bytes (typeName : Slice U8) : List Nat :=
  typeName.val.map (·.val)

private theorem suffixLength : (ascii "Exception").length = 9 := by decide

private theorem suffixBytes : SUFFIX.val.map (·.val) = ascii "Exception" := by
  simp [global_simps, Array.make, ascii]

private theorem suffixByte (j : Nat) (h : j < 9) :
    (SUFFIX.val[j]'(by scalar_tac)).val = (ascii "Exception")[j]'(by rw [suffixLength]; exact h) := by
  simp [← suffixBytes]

private theorem loopMatches (typeName : Slice U8) (stem : Usize) (hlen : stem.val + 9 = typeName.length) :
    ∀ (n : Nat) (i : Usize) (flag : Bool), 9 - i.val = n →
      judge_loop typeName stem i flag ⦃ r =>
        (r = true ↔ flag = true ∧ ∀ j, i.val ≤ j → (h : j < 9) →
          typeName.val[stem.val + j]'(by scalar_tac) = SUFFIX.val[j]'(by scalar_tac)) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i flag hn
    rw [judge_loop]
    step as ⟨ s, hs ⟩
    have hnot : ¬ (i < Slice.len s) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact ⟨fun h => ⟨h, fun j hj hlt => by scalar_tac⟩, fun h => h.1⟩
  | succ k ih =>
    intro i flag hn
    rw [judge_loop]
    step as ⟨ s, hs ⟩
    have hlt : i < Slice.len s := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ at_, hat ⟩
    step as ⟨ x, hx ⟩
    step as ⟨ y, hy ⟩
    have hx' : x = typeName.val[stem.val + i.val]'(by scalar_tac) := by simp [hx, hat]
    by_cases heq : x = y
    · have hb : (x != y) = false := by simp [heq]
      simp only [hb, Bool.false_eq_true, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 flag (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨hprev, rest⟩
        refine ⟨hprev, fun j hji hjl => ?_⟩
        rcases Nat.lt_or_ge i.val j with hgt | hle
        · exact rest j (by scalar_tac) hjl
        · have hji' : j = i.val := Nat.le_antisymm hle hji
          subst hji'
          rw [← hx', heq, hy]
      · rintro ⟨hprev, hall⟩
        exact ⟨hprev, fun j hji hjl => hall j (by scalar_tac) hjl⟩
    · have hb : (x != y) = true := by simp [heq]
      simp only [hb, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 false (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      simp only [Bool.false_eq_true, false_and, false_iff]
      rintro ⟨_, hall⟩
      apply heq
      rw [hx', hy]
      exact hall i.val (Nat.le_refl _) (by scalar_tac)

private theorem dropIsSuffix (typeName : Slice U8) (stem : Nat) (hlen : stem + 9 = typeName.length) :
    (∀ j, (h : j < 9) → typeName.val[stem + j]'(by scalar_tac) = SUFFIX.val[j]'(by scalar_tac)) ↔
      (bytes typeName).drop stem = ascii "Exception" := by
  have hl : typeName.val.length = stem + 9 := by scalar_tac
  constructor
  · intro hall
    apply List.ext_getElem
    · simp [bytes, suffixLength, hl]
    · intro j h1 h2
      have hj : j < 9 := by rw [suffixLength] at h2; exact h2
      rw [← suffixByte j hj, ← hall j hj]
      simp [bytes]
  · intro heq j hj
    apply UScalar.eq_of_val_eq
    rw [suffixByte j hj]
    have hd : j < ((bytes typeName).drop stem).length := by rw [heq, suffixLength]; exact hj
    rw [← List.getElem_of_eq heq hd]
    simp [bytes]

/-- The verdict asks for a rename exactly when the name is a stem followed by `Exception`, and it
    returns the length of that stem. No name makes the verdict fail. -/
theorem renameIffStem (typeName : Slice U8) :
    judge typeName ⦃ v => ∀ n : Usize, v = Verdict.Rename n ↔
      ∃ stem, bytes typeName = stem ++ ascii "Exception" ∧ stem.length = n.val ⦄ := by
  have hbytes : (bytes typeName).length = typeName.length := by simp [bytes]
  have hstem : ∀ stem, bytes typeName = stem ++ ascii "Exception" → stem.length + 9 = typeName.length := by
    intro stem h
    rw [← hbytes, h, List.length_append, suffixLength]
  unfold judge
  step as ⟨ s, hs ⟩
  split
  · rename_i hshort
    simp only [WP.spec_ok]
    intro n
    simp only [reduceCtorEq, false_iff]
    rintro ⟨stem, h, _⟩
    have := hstem stem h
    scalar_tac
  · rename_i hlong
    step as ⟨ s1, hs1 ⟩
    step as ⟨ m, hm ⟩
    have hlen : m.val + 9 = typeName.length := by scalar_tac
    step with loopMatches typeName m hlen _ 0#usize true rfl as ⟨ r, hr ⟩
    have hdrop : r = true ↔ (bytes typeName).drop m.val = ascii "Exception" := by
      rw [hr, ← dropIsSuffix typeName m.val hlen]
      simp
    have hunique : ∀ stem, bytes typeName = stem ++ ascii "Exception" → stem.length = m.val := by
      intro stem h
      have := hstem stem h
      scalar_tac
    split
    · rename_i htrue
      simp only [WP.spec_ok]
      intro n
      constructor
      · intro h
        cases h
        refine ⟨(bytes typeName).take m.val, ?_, ?_⟩
        · rw [← hdrop.mp htrue, List.take_append_drop]
        · rw [List.length_take, hbytes]
          scalar_tac
      · rintro ⟨stem, h, hn⟩
        rw [hunique stem h] at hn
        rw [UScalar.eq_of_val_eq hn]
    · rename_i hfalse
      simp only [WP.spec_ok]
      intro n
      simp only [reduceCtorEq, false_iff]
      rintro ⟨stem, h, _⟩
      apply hfalse
      rw [hdrop, h, ← hunique stem h, List.drop_left]

/-- The verdict accepts exactly the names that the rule does not forbid. -/
theorem acceptedIffAllowed (typeName : Slice U8) :
    judge typeName ⦃ v => v = Verdict.Accepted ↔ ¬ Forbidden (bytes typeName) ⦄ := by
  refine WP.spec_mono (renameIffStem typeName) ?_
  intro v hv
  cases v with
  | Accepted =>
    simp only [true_iff]
    rintro ⟨stem, h⟩
    have hle : stem.length ≤ typeName.length := by
      have : (bytes typeName).length = typeName.length := by simp [bytes]
      rw [← this, h, List.length_append]
      exact Nat.le_add_right _ _
    have hbound : stem.length < 2 ^ UScalarTy.Usize.numBits := by scalar_tac
    have := (hv (UScalar.ofNatCore stem.length hbound)).mpr
      ⟨stem, h, by simp only [UScalar.ofNatCore_val_eq]⟩
    cases this
  | Rename n =>
    obtain ⟨stem, h, _⟩ := (hv n).mp rfl
    simp only [reduceCtorEq, false_iff, not_not]
    exact ⟨stem, h⟩

/-- A name whose last character differs from the last one of `Exception` is allowed. -/
private theorem endingAllowed (stem ending : List Nat) (hpos : ending ≠ [])
    (hlast : ending.getLast? ≠ (ascii "Exception").getLast?) : ¬ Forbidden (stem ++ ending) := by
  rintro ⟨other, h⟩
  have hne : ascii "Exception" ≠ [] := by decide
  have := congrArg List.getLast? h
  rw [List.getLast?_append_of_ne_nil _ hpos, List.getLast?_append_of_ne_nil _ hne] at this
  exact hlast this

/-- The suggested name never breaks the rule again, whatever the stem is. -/
theorem suggestionAccepted (typeName : Slice U8) (stem : List Nat) (h : bytes typeName = suggested stem) :
    judge typeName ⦃ v => v = Verdict.Accepted ⦄ := by
  refine WP.spec_mono (acceptedIffAllowed typeName) ?_
  intro v hv
  rw [hv, h]
  exact endingAllowed stem _ (by decide) (by decide)

/-- `Exception` alone has an empty stem, so it is renamed to `Error`. -/
theorem bareExceptionRenamed (typeName : Slice U8) (h : bytes typeName = ascii "Exception") :
    judge typeName ⦃ v => v = Verdict.Rename 0#usize ⦄ := by
  refine WP.spec_mono (renameIffStem typeName) ?_
  intro v hv
  exact (hv 0#usize).mpr ⟨[], by simpa using h, by simp⟩

/-- The rule is about the end of a name: a name whose last character is not `n`, such as
    `ExceptionTable`, is allowed wherever `Exception` occurs in it. -/
theorem otherEndingAccepted (typeName : Slice U8) (stem ending : List Nat) (hpos : ending ≠ [])
    (hlast : ending.getLast? ≠ some 'n'.toNat) (h : bytes typeName = stem ++ ending) :
    judge typeName ⦃ v => v = Verdict.Accepted ⦄ := by
  refine WP.spec_mono (acceptedIffAllowed typeName) ?_
  intro v hv
  rw [hv, h]
  exact endingAllowed stem ending hpos (by simpa [ascii] using hlast)

/-- The comparison is case-sensitive: a name that ends in `exception` is allowed. -/
theorem lowerCaseAccepted (typeName : Slice U8) (stem : List Nat)
    (h : bytes typeName = stem ++ ascii "exception") : judge typeName ⦃ v => v = Verdict.Accepted ⦄ := by
  refine WP.spec_mono (acceptedIffAllowed typeName) ?_
  intro v hv
  rw [hv, h]
  rintro ⟨other, heq⟩
  have := (List.append_inj' heq (by decide)).2
  revert this
  decide

end ExceptionTypeName
