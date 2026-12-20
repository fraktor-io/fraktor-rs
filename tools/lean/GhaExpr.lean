-- SPDX-License-Identifier: Apache-2.0
import GhaExpr.Funs

open Aeneas Aeneas.Std Result
namespace gha_expr_domain

/-- `null`, `false`, `0`, and `""` are falsy; `true`, `"0"`, `"1"`, and non-empty words are truthy. -/
theorem truthy_falsy_atoms :
    truthy Atom.Null = ok false ∧
    truthy (Atom.Bool false) = ok false ∧
    truthy (Atom.Int 0#i64) = ok false ∧
    truthy Atom.StrEmpty = ok false := by
  exact ⟨rfl, rfl, by simp [truthy], rfl⟩

theorem truthy_truthy_atoms (tag : Std.U8) :
    truthy (Atom.Bool true) = ok true ∧
    truthy Atom.StrZero = ok true ∧
    truthy Atom.StrOne = ok true ∧
    truthy (Atom.StrWord tag) = ok true := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Loose equality coerces non-string pairs to numbers (`null == 0`, `false == 0`, `true == 1`,
    `"" == 0`, `"0" == 0`), whereas two strings compare structurally (`"" != "0"`). -/
theorem loose_eq_coercions :
    loose_eq Atom.Null (Atom.Int 0#i64) = ok true ∧
    loose_eq (Atom.Bool false) (Atom.Int 0#i64) = ok true ∧
    loose_eq (Atom.Bool true) (Atom.Int 1#i64) = ok true ∧
    loose_eq Atom.StrEmpty (Atom.Int 0#i64) = ok true ∧
    loose_eq Atom.StrZero (Atom.Int 0#i64) = ok true ∧
    loose_eq Atom.StrEmpty Atom.StrZero = ok false := by
  simp [loose_eq, is_str, to_num]

/-- Non-numeric string compared with a number coerces to NaN and is never equal. -/
theorem loose_eq_word_vs_int_false (tag : Std.U8) (n : Std.I64) :
    loose_eq (Atom.StrWord tag) (Atom.Int n) = ok false := by
  simp [loose_eq, is_str, to_num]

/-- Logical negation inverts truthiness into a boolean atom. -/
theorem eval_not_inverts_truthy (v : Atom) (b : Bool) (h : truthy v = ok b) :
    eval_not v = ok (Atom.Bool (!b)) := by
  simp [eval_not, h]

/-- `&&` short-circuits to `left` when `left` is falsy, and yields `right` when `left` is truthy. -/
theorem eval_and_short_circuit_falsy (left right : Atom) (h : truthy left = ok false) :
    eval_and left right = ok left := by
  simp [eval_and, h]

theorem eval_and_short_circuit_truthy (left right : Atom) (h : truthy left = ok true) :
    eval_and left right = ok right := by
  simp [eval_and, h]

/-- `||` short-circuits to `left` when `left` is truthy, and yields `right` when `left` is falsy. -/
theorem eval_or_short_circuit_truthy (left right : Atom) (h : truthy left = ok true) :
    eval_or left right = ok left := by
  simp [eval_or, h]

theorem eval_or_short_circuit_falsy (left right : Atom) (h : truthy left = ok false) :
    eval_or left right = ok right := by
  simp [eval_or, h]

/-- `!=` is the exact boolean negation of `==`. -/
theorem eval_ne_negates_eq (left right : Atom) (b : Bool) (h : loose_eq left right = ok b) :
    eval_eq left right = ok (Atom.Bool b) ∧ eval_ne left right = ok (Atom.Bool (!b)) := by
  simp [eval_eq, eval_ne, h]

/-- Composite `==` holds for matching kinds iff both refer to the same immutable instance. -/
theorem composite_ref_eq_same_kind (k : CompositeKind) (s : Bool) :
    composite_ref_eq k k s = ok s := by
  cases k <;> simp [composite_ref_eq]

/-- Composite `==` is always false across `Array` and `Object`. -/
theorem composite_ref_eq_diff_kind (s : Bool) :
    composite_ref_eq CompositeKind.Array CompositeKind.Object s = ok false ∧
    composite_ref_eq CompositeKind.Object CompositeKind.Array s = ok false := by
  exact ⟨by simp [composite_ref_eq], by simp [composite_ref_eq]⟩

/-- Composite `!=` is the exact boolean negation of `composite_ref_eq`. -/
theorem composite_ref_ne_negates_eq (l r : CompositeKind) (s b : Bool)
    (h : composite_ref_eq l r s = ok b) :
    composite_ref_ne l r s = ok (!b) := by
  simp [composite_ref_ne, h]

/-- Short-circuit branch selection: `&&` evaluates right iff left is truthy; `||` iff falsy. -/
theorem select_and_or_spec (b : Bool) :
    select_and_right b = ok b ∧ select_or_right b = ok (!b) := by
  exact ⟨rfl, rfl⟩

end gha_expr_domain
