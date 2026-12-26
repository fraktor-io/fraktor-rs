-- SPDX-License-Identifier: Apache-2.0
import ItfCache.Funs

/-!
Which edits of `--mutant-edits` make a mutant of a `.qnt` closure (#2957).

`Holds` states for each verdict on one edit the situation that it reports, and `ListHolds` does so
for the verdict on the whole list. The extracted functions return a verdict exactly in its
situation, for every value of the facts and every `u32` count of matches.

The facts themselves are read from the texts by `xtask` and are not extracted. The tests of
`apply_mutant_edits` cover that step.
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain.MutantEdit

/-- The edit asks for a change: it names a text and another one in its place. -/
def AsksForChange (f : MutantEditFacts) : Prop :=
  f.find_is_empty = false ∧ f.replace_equals_find = false

/-- The target is a file of the closure at a safe `.qnt` path. -/
def TargetKnown (f : MutantEditFacts) : Prop :=
  f.target_path_valid = true ∧ f.target_in_closure = true

/-- The text of the target can be searched. -/
def Searchable (f : MutantEditFacts) : Prop :=
  AsksForChange f ∧ TargetKnown f ∧ f.target_is_utf8 = true

/-- The situation that a verdict on one edit reports. -/
def Holds (f : MutantEditFacts) : MutantEditVerdict → Prop
  | .Apply => Searchable f ∧ f.match_count.val = 1
  | .EmptyFind => f.find_is_empty = true
  | .NoOpReplacement => f.find_is_empty = false ∧ f.replace_equals_find = true
  | .InvalidTargetPath => AsksForChange f ∧ f.target_path_valid = false
  | .TargetOutsideClosure =>
    AsksForChange f ∧ f.target_path_valid = true ∧ f.target_in_closure = false
  | .TargetNotUtf8 => AsksForChange f ∧ TargetKnown f ∧ f.target_is_utf8 = false
  | .NoMatch => Searchable f ∧ f.match_count.val = 0
  | .AmbiguousMatch => Searchable f ∧ 2 ≤ f.match_count.val

/-- The situation that a verdict on the whole list reports. -/
def ListHolds (has_edits closure_changed : Bool) : MutantEditListVerdict → Prop
  | .Accept => has_edits = true ∧ closure_changed = true
  | .NoEdits => has_edits = false
  | .ClosureUnchanged => has_edits = true ∧ closure_changed = false

/-- The verdict on one edit is `v` exactly in the situation that `v` reports. -/
theorem mutant_edit_verdict_iff (f : MutantEditFacts) (v : MutantEditVerdict) :
    mutant_edit_verdict f = ok v ↔ Holds f v := by
  cases f with
  | mk empty same path inside utf8 count =>
    have hcount : count.val = 0 ∨ count.val = 1 ∨
        (count.val ≠ 0 ∧ count.val ≠ 1 ∧ 2 ≤ count.val) := by scalar_tac
    have hzero : count = 0#u32 ↔ count.val = 0 := by scalar_tac
    have hmany : count > 1#u32 ↔ 2 ≤ count.val := by scalar_tac
    cases empty <;> cases same <;> cases path <;> cases inside <;> cases utf8 <;>
      rcases hcount with h | h | h <;> cases v <;>
      simp [mutant_edit_verdict, Holds, Searchable, AsksForChange, TargetKnown, hzero, hmany, h]

/-- An edit is applied exactly when it asks for a change and its text occurs once in a readable
    `.qnt` file of the closure. -/
theorem mutant_edit_apply_iff (f : MutantEditFacts) :
    mutant_edit_verdict f = ok .Apply ↔
      f.find_is_empty = false ∧ f.replace_equals_find = false ∧ f.target_path_valid = true ∧
        f.target_in_closure = true ∧ f.target_is_utf8 = true ∧ f.match_count.val = 1 := by
  simp [mutant_edit_verdict_iff, Holds, Searchable, AsksForChange, TargetKnown, and_assoc]

/-- The verdict on the list is `v` exactly in the situation that `v` reports. -/
theorem mutant_edit_list_verdict_iff (has_edits closure_changed : Bool)
    (v : MutantEditListVerdict) :
    mutant_edit_list_verdict has_edits closure_changed = ok v ↔
      ListHolds has_edits closure_changed v := by
  cases has_edits <;> cases closure_changed <;> cases v <;>
    simp [mutant_edit_list_verdict, ListHolds]

/-- A list makes a mutant exactly when it holds an edit and the edits together change the
    closure. -/
theorem mutant_edit_list_accept_iff (has_edits closure_changed : Bool) :
    mutant_edit_list_verdict has_edits closure_changed = ok .Accept ↔
      has_edits = true ∧ closure_changed = true :=
  mutant_edit_list_verdict_iff has_edits closure_changed .Accept

end itf_cache_domain.MutantEdit
