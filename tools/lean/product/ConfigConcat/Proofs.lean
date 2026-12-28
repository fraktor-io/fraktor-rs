-- SPDX-License-Identifier: Apache-2.0
import ConfigConcat.Funs

/-! Formal proofs for `fraktor-config-kernel-domain::concat` (`ConcatKind`, `ConcatDecision`,
`IndexKey`, #1009). -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open concat.concat_decision concat.concat_kind concat.index_key

/-- Two values join into a string exactly when both are simple values. -/
theorem concat_strings_is_string (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .JoinStrings ↔ left = .Simple ∧ right = .Simple := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- Two values append into a list exactly when both are lists, or when one is a list and the
    other is an object that has a list index key. -/
theorem concat_lists_is_list (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .AppendLists ↔
      (left = .List ∧ (right = .List ∨ right = .IndexedObject)) ∨
      (left = .IndexedObject ∧ right = .List) := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- Two values merge into an object exactly when both are objects, indexed or not. -/
theorem concat_objects_merges (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .MergeObjects ↔
      (left = .Object ∨ left = .IndexedObject) ∧ (right = .Object ∨ right = .IndexedObject) := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- A concatenation is rejected exactly when a simple value meets a list or an object, or when a
    list meets an object without a list index key. -/
theorem concat_mixed_rejected (left right : ConcatKind) :
    ConcatDecision.decide left right = ok .Reject ↔
      (left = .Simple ∧ right ≠ .Simple) ∨ (left ≠ .Simple ∧ right = .Simple) ∨
      (left = .List ∧ right = .Object) ∨ (left = .Object ∧ right = .List) := by
  cases left <;> cases right <;> simp [ConcatDecision.decide]

/-- The whitespace between two values survives exactly when both are simple values. -/
theorem whitespace_kept_between_strings_only (left right : ConcatKind) :
    (do let decision ← ConcatDecision.decide left right
        ConcatDecision.keeps_whitespace decision) = ok true ↔ left = .Simple ∧ right = .Simple := by
  cases left <;> cases right <;> simp [ConcatDecision.decide, ConcatDecision.keeps_whitespace]

/-- An ASCII digit byte. -/
def IsDigit (b : Std.U8) : Prop := 48 ≤ b.val ∧ b.val ≤ 57

/-- The decimal numeral `bytes` read after a prefix whose value is `acc`. -/
def numeral (acc : Nat) (bytes : List Std.U8) : Nat :=
  bytes.foldl (fun n b => n * 10 + (b.val - 48)) acc

private theorem numeral_ge (bytes : List Std.U8) : ∀ acc : Nat, acc ≤ numeral acc bytes := by
  induction bytes with
  | nil => intro acc; exact Nat.le_refl _
  | cons b rest ih =>
    intro acc
    refine Nat.le_trans ?_ (ih (acc * 10 + (b.val - 48)))
    scalar_tac

private theorem parse_loop_stops (key : Slice Std.U8) (value : Std.U64) (idx : Std.Usize) :
    IndexKey.parse_loop key false value idx = ok (false, value) := by
  rw [IndexKey.parse_loop]
  simp only [Bool.false_eq_true, ↓reduceIte]

private theorem parse_loop_spec (key : Slice Std.U8) :
    ∀ (rest : List Std.U8) (value : Std.U64) (idx : Std.Usize), key.val.drop idx.val = rest →
      IndexKey.parse_loop key true value idx ⦃ r =>
        (r.1 = true ∧ (∀ b ∈ rest, IsDigit b) ∧ r.2.val = numeral value.val rest) ∨
        (r.1 = false ∧ ¬ ((∀ b ∈ rest, IsDigit b) ∧ numeral value.val rest ≤ U64.max)) ⦄ := by
  intro rest
  induction rest with
  | nil =>
    intro value idx hdrop
    rw [IndexKey.parse_loop]
    have hlen : key.val.length ≤ idx.val := List.drop_eq_nil_iff.mp hdrop
    have hnot : ¬ (idx < Slice.len key) := by scalar_tac
    simp only [↓reduceIte, hnot, WP.spec_ok]
    exact Or.inl ⟨trivial, by simp, rfl⟩
  | cons b rest ih =>
    intro value idx hdrop
    rw [IndexKey.parse_loop]
    have hlen : idx.val < key.val.length := by
      by_contra h
      rw [List.drop_eq_nil_iff.mpr (Nat.le_of_not_lt h)] at hdrop
      cases hdrop
    have hcons := List.drop_eq_getElem_cons hlen
    rw [hdrop] at hcons
    injection hcons with hb hrest
    have hlt : idx < Slice.len key := by scalar_tac
    have hidx : Slice.index_usize key idx = ok b := by
      simp [Slice.index_usize, hlen, hb]
    simp only [↓reduceIte, hlt, hidx, bind_ok]
    by_cases hlow : b < 48#u8
    · simp only [hlow, ↓reduceIte, parse_loop_stops, WP.spec_ok]
      refine Or.inr ⟨trivial, fun h => ?_⟩
      have hd := (h.1 b List.mem_cons_self).1
      scalar_tac
    · simp only [hlow, ↓reduceIte]
      step as ⟨i1, hi1⟩
      simp only [lift, bind_ok]
      have hcast : (UScalar.cast .U64 i1).val = i1.val := by scalar_tac
      generalize UScalar.cast .U64 i1 = digit at hcast ⊢
      by_cases hhigh : digit > 9#u64
      · simp only [hhigh, ↓reduceIte, parse_loop_stops, WP.spec_ok]
        refine Or.inr ⟨trivial, fun h => ?_⟩
        have hd := (h.1 b List.mem_cons_self).2
        scalar_tac
      · simp only [hhigh, ↓reduceIte]
        have hmaxval : core.num.U64.MAX.val = U64.max := by
          simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]
        step as ⟨i2, hi2⟩
        step as ⟨i3, hi3⟩
        have hnum : numeral value.val (b :: rest) = numeral (value.val * 10 + digit.val) rest := by
          have hdigit : b.val - 48 = digit.val := by scalar_tac
          simp only [numeral, List.foldl_cons, hdigit]
        by_cases hbig : value > i3
        · simp only [hbig, ↓reduceIte, parse_loop_stops, WP.spec_ok]
          refine Or.inr ⟨trivial, fun h => ?_⟩
          have hle := numeral_ge rest (value.val * 10 + digit.val)
          have hmax := h.2
          rw [hnum] at hmax
          scalar_tac
        · simp only [hbig, ↓reduceIte]
          step as ⟨i4, hi4⟩
          step as ⟨value1, hvalue1⟩
          step as ⟨idx1, hidx1⟩
          have hdrop1 : key.val.drop idx1.val = rest := by rw [hidx1]; exact hrest.symm
          refine WP.spec_mono (ih value1 idx1 hdrop1) ?_
          intro r hr
          have hvalue : value1.val = value.val * 10 + digit.val := by scalar_tac
          have hdigit : IsDigit b := ⟨by scalar_tac, by scalar_tac⟩
          rw [hnum]
          rw [hvalue] at hr
          simpa [hdigit] using hr

/-- A key is a list index exactly when it is a non-empty run of ASCII digits whose value fits in
    `u64`, and the index carries that value. A sign, a letter, or an empty key never qualifies. -/
theorem index_key_non_negative_only (key : Slice Std.U8) :
    IndexKey.parse key ⦃ r => ∀ index : IndexKey, r = some index ↔
      key.val ≠ [] ∧ (∀ b ∈ key.val, IsDigit b) ∧ index.value.val = numeral 0 key.val ⦄ := by
  unfold IndexKey.parse
  by_cases hempty : key.val = []
  · have hlen : (Slice.len key != 0#usize) = false := by
      have : Slice.len key = 0#usize := by scalar_tac
      simp [this]
    simp [hlen, parse_loop_stops, hempty]
  · have hlen : (Slice.len key != 0#usize) = true := by
      have : key.val.length ≠ 0 := fun h => hempty (List.length_eq_zero_iff.mp h)
      have : Slice.len key ≠ 0#usize := by scalar_tac
      simp [this]
    simp only [hlen]
    refine WP.spec_bind (parse_loop_spec key key.val 0#u64 0#usize (by simp)) ?_
    rintro ⟨valid, value⟩ (⟨hv, hdigits, hvalue⟩ | ⟨hv, hbad⟩)
    · subst hv
      have hnum : value.val = numeral 0 key.val := by simpa using hvalue
      simp only [uncurry_apply_pair, ↓reduceIte, WP.spec_ok, Option.some.injEq]
      intro index
      constructor
      · rintro rfl
        exact ⟨hempty, hdigits, hnum⟩
      · rintro ⟨_, _, h⟩
        exact congrArg IndexKey.mk (UScalar.eq_of_val_eq (hnum.trans h.symm))
    · subst hv
      simp only [uncurry_apply_pair, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      intro index
      constructor
      · intro h; cases h
      · rintro ⟨_, hdigits, h⟩
        have hmax : index.value.val ≤ U64.max := by scalar_tac
        rw [h] at hmax
        exact absurd ⟨hdigits, by simpa using hmax⟩ hbad

/-- Two index keys order by the numbers they spell, not by their text. -/
theorem index_order_numeric (left right : Slice Std.U8) (x y : IndexKey)
    (hx : IndexKey.parse left = ok (some x)) (hy : IndexKey.parse right = ok (some y)) :
    ∃ i j, IndexKey.impl.value x = ok i ∧ IndexKey.impl.value y = ok j ∧
      (i < j ↔ numeral 0 left.val < numeral 0 right.val) := by
  have hl := index_key_non_negative_only left
  have hr := index_key_non_negative_only right
  rw [hx, WP.spec_ok] at hl
  rw [hy, WP.spec_ok] at hr
  have hl := ((hl x).mp rfl).2.2
  have hr := ((hr y).mp rfl).2.2
  refine ⟨x.value, y.value, rfl, rfl, ?_⟩
  rw [← hl, ← hr]
  exact UScalar.lt_equiv x.value y.value

end fraktor_config_kernel_domain
