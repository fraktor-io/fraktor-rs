-- SPDX-License-Identifier: Apache-2.0
import LedgerScalaCases.Funs

open Aeneas Aeneas.Std Result
open ledger_scala_cases_domain

namespace LedgerScalaCases

/-- A pass over an input of `chars` characters, bounded by `k` examinations per character, may
make `steps` examinations exactly when `steps ≤ k * chars + (k - 1)`: `k` per character, rounded
down to whole groups of `k`. The triple-quote pass and the declaration scan both ask this after
every examination, with the bound the CLI was given (8 for the ledger). -/
theorem within_bound_spec (steps chars k : Std.Usize) (hk : 0 < k.val) :
    bound.within_bound steps chars k = ok (decide (steps.val ≤ k.val * chars.val + (k.val - 1))) := by
  obtain ⟨q, hq, hval⟩ := UScalar.div_spec steps (Nat.pos_iff_ne_zero.mp hk)
  have hq_val : q.val = steps.val / k.val := hval
  have key : q ≤ chars ↔ steps.val ≤ k.val * chars.val + (k.val - 1) := by
    show q.val ≤ chars.val ↔ _
    rw [hq_val]
    exact Nat.div_le_iff_le_mul_add_pred hk
  unfold bound.within_bound
  rw [hq]
  simp only [bind_tc_ok, bind_ok]
  exact congrArg ok (decide_eq_decide.mpr key)

/-! ## The reader's line rule -/

/-- Whether a stretch of the line holds a declaration site. -/
def anySites : decision.Sites → Bool
  | .None => false
  | _ => true

/-- The seven rules that make a line unread, each stated on its own: more declarations than the
heading or case read (several, or one on a line that reads none), a declaration after a line that
ended in `+`, a line that completes a declaration begun before it, a brace after a line that ended
in a heading keyword, `it should "` that is not a case, a declaration keyword left after what was
read, and a declaration site after what was read. -/
def unreadRule (f : decision.LineFacts) (c : decision.Carry) : Bool :=
  (match f.declarations with
    | .Several => true
    | .One => !f.matched
    | .None => false)
  || (c.ended_with_plus && (f.matched || anySites f.declarations || f.continuation))
  || (c.can_continue_decl && f.continuation)
  || (c.ended_with_heading_kw && f.opens_with_brace)
  || (!f.matched && f.it_should_quote)
  || f.residual_keyword
  || (f.matched && anySites f.residual_declarations)

/-- `line_unread` is exactly the seven rules: it rejects a line when one of them holds and reads it
when none does. The extraction binds the `Sites` match and each `any` through `Result`, whose `bind`
does not reduce by `rfl`, so each case unfolds them and rewrites the binds with `bind_ok`. -/
theorem line_unread_spec (f : decision.LineFacts) (c : decision.Carry) :
    decision.line_unread f c = ok (unreadRule f c) := by
  obtain ⟨d, m, cont, brace, itq, rk, rd⟩ := f
  obtain ⟨p, cc, hk⟩ := c
  cases d <;> cases m <;> cases cont <;> cases brace <;> cases itq <;> cases rk <;> cases rd <;> cases p <;>
    cases cc <;> cases hk <;> simp [decision.line_unread, decision.any, unreadRule, anySites, bind_ok]

/-! ## How a count of declaration sites reaches the rules -/

/-- No declaration site. -/
theorem sites_of_none (n : Std.Usize) (h : n.val = 0) : decision.Sites.of n = ok decision.Sites.None := by
  unfold decision.Sites.of
  rw [h]
  rfl

/-- One declaration site. -/
theorem sites_of_one (n : Std.Usize) (h : n.val = 1) : decision.Sites.of n = ok decision.Sites.One := by
  unfold decision.Sites.of
  rw [h]
  rfl

/-- Two or more declaration sites are `Several`, which `line_unread_spec` rejects whatever the
line matched. -/
theorem sites_of_several (n : Std.Usize) (h : 2 ≤ n.val) : decision.Sites.of n = ok decision.Sites.Several := by
  obtain ⟨k, hk⟩ := Nat.exists_eq_add_of_le h
  unfold decision.Sites.of
  rw [hk, Nat.add_comm]
  rfl

/-! ## The outcome of a file -/

/-- A case found twice makes the file unreadable, whatever else it holds. -/
theorem declared_twice (found distinct : Std.Usize) (h : distinct ≠ found) :
    decision.file_outcome found distinct = ok decision.FileOutcome.DeclaredTwice := by
  unfold decision.file_outcome
  simp [h]

/-- A file with no case is unreadable: its cases are inherited or generated. -/
theorem no_case : decision.file_outcome 0#usize 0#usize = ok decision.FileOutcome.NoCase := by
  unfold decision.file_outcome
  simp

/-- A file whose cases all differ, and that has one, is read. -/
theorem read_distinct (n : Std.Usize) (h : n ≠ 0#usize) :
    decision.file_outcome n n = ok decision.FileOutcome.Read := by
  unfold decision.file_outcome
  simp [h]

end LedgerScalaCases
