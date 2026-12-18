-- SPDX-License-Identifier: Apache-2.0
import Coverage.Funs

namespace Coverage
open Aeneas Aeneas.Std Result coverage_domain

theorem input_complete (owner raw indexed : Bool) :
    aligned owner raw indexed = ok true ↔ owner = true ∧ raw = true ∧ indexed = true := by
  cases owner <;> cases raw <;> cases indexed <;> simp [aligned]

theorem publish_iff (inventory checked mismatch aborted : Bool) :
    accept inventory checked mismatch aborted = ok true ↔
      inventory = true ∧ checked = true ∧ mismatch = false ∧ aborted = false := by
  cases inventory <;> cases checked <;> cases mismatch <;> cases aborted <;> simp [accept]

theorem no_loss (a b : Bool) : coverage_domain.union a b = ok (a || b) := by
  cases a <;> rfl

theorem idempotent (a : Bool) : coverage_domain.union a a = ok a := by
  cases a <;> rfl

theorem commutative (a b : Bool) : coverage_domain.union a b = coverage_domain.union b a := by
  cases a <;> cases b <;> rfl

theorem associative (a b c : Bool) :
    (do let x ← coverage_domain.union a b; coverage_domain.union x c) =
    (do let y ← coverage_domain.union b c; coverage_domain.union a y) := by
  cases a <;> cases b <;> cases c <;> simp [coverage_domain.union]

theorem missed_retained :
    coverage_domain.union true false = ok true ∧ coverage_domain.union false false = ok false := by
  constructor <;> rfl

theorem macro_site (body single closure : Bool) :
    shared_site body single closure = ok true ↔ body = true ∧ single = true ∧ closure = true := by
  cases body <;> cases single <;> cases closure <;> simp [shared_site]

theorem wrapped_iff (exponent : Std.U32) : wrapped exponent = ok true ↔ 18 ≤ exponent.val := by
  simp [wrapped] <;> scalar_tac

theorem real_counts_are_not_wrapped (exponent : Std.U32) (h : exponent.val < 18) :
    wrapped exponent = ok false := by
  simp [wrapped] <;> scalar_tac

theorem unwrapped_lines_agree_exactly (file function : Option Bool) :
    lines_agree file function false = ok (decide (file = function)) := by
  cases file <;> cases function <;> simp [lines_agree]

theorem agreement_keeps_line_presence (file function : Option Bool) (w : Bool)
    (h : lines_agree file function w = ok true) : file.isSome = function.isSome := by
  cases file <;> cases function <;> cases w <;> simp_all [lines_agree]

theorem wrapped_lines_relax_only_the_hit_bit (file function : Option Bool) :
    lines_agree file function true = ok (file.isSome == function.isSome) := by
  cases file <;> cases function <;> simp [lines_agree]

end Coverage
