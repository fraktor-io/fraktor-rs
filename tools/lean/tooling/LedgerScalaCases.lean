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
  simp only [bind_ok]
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

/-! ## The wrapper of a case body -/

/-- The bytes of the one method that may stand between `in` and the brace of a counted case: the
`assertAllStagesStopped` of Pekko v2.0.0
`stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl/StreamTestKit.scala:56`,
which takes one block and runs it once. Every other word is
refused, as `new-setup`, `other-wrapper` and `pending` of `UNREAD_CASES` are in
`tools/xtask/specs/ledger_scala_cases_read.qnt`. -/
def wrapperName : List Nat := "assertAllStagesStopped".toList.map Char.toNat

theorem counted_wrapper_loop_spec (word expected : Slice Std.U8) (i : Std.Usize)
    (hlen : word.length = expected.length) (hi : i.val ≤ expected.length)
    (hpre : ∀ k < i.val, word.val[k]? = expected.val[k]?) :
    decision.counted_wrapper_loop word expected i ⦃ r => (r = true ↔ word.val = expected.val) ⦄ := by
  unfold decision.counted_wrapper_loop
  refine loop.spec_decr_nat
    (fun j : Std.Usize => expected.length - j.val)
    (fun j => j.val ≤ expected.length ∧ ∀ k < j.val, word.val[k]? = expected.val[k]?)
    _ _ _ ?_ ⟨hi, hpre⟩
  rintro j ⟨hj, hpre⟩
  unfold decision.counted_wrapper_loop.body
  dsimp only
  split
  · rename_i hlt
    step as ⟨x, hx⟩
    step as ⟨y, hy⟩
    have hxw : word.val[j.val]? = some x := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hx]
    have hyn : expected.val[j.val]? = some y := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hy]
    split
    · rename_i hne
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      intro h
      rw [h, hyn] at hxw
      simp at hxw
      simp [hxw] at hne
    · rename_i heq
      step as ⟨j1, hj1⟩
      refine ⟨by scalar_tac, fun k hk => ?_, by scalar_tac⟩
      rcases Nat.lt_or_ge k j.val with hk' | hk'
      · exact hpre k hk'
      · have hkj : k = j.val := by scalar_tac
        have hxy : x = y := UScalar.eq_of_val_eq (by simpa using heq)
        rw [hkj, hxw, hyn, hxy]
  · rename_i hge
    simp only [WP.spec_ok, true_iff]
    apply List.ext_getElem?
    intro k
    by_cases hk : k < expected.length
    · exact hpre k (by scalar_tac)
    · rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]

/-- For every byte string, the empty one, a prefix and an extension of the name included, the reader
answers, and it counts the word exactly when the word is the name. So no other wrapper is counted. -/
theorem counted_wrapper_iff (word : Slice Std.U8) :
    decision.counted_wrapper word ⦃ r => (r = true ↔ word.val.map (fun b => b.val) = wrapperName) ⦄ := by
  unfold decision.counted_wrapper
  step as ⟨expected, hexpected⟩
  have hbytes : expected.val.map (fun b => b.val) = wrapperName := by
    simp [hexpected, Array.to_slice, Array.make, wrapperName]
  have hinj : word.val.map (fun b => b.val) = wrapperName ↔ word.val = expected.val := by
    rw [← hbytes]
    exact List.map_inj_right (fun _ _ h => UScalar.eq_of_val_eq h)
  rw [hinj]
  split
  · rename_i hlen
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro h
    have : word.length = expected.length := by simp [Slice.length, h]
    scalar_tac
  · rename_i hlen
    exact counted_wrapper_loop_spec word expected 0#usize (by scalar_tac) (by simp) (by intro k hk; simp at hk)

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
