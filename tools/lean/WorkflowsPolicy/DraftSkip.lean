-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

open Aeneas Aeneas.Std Result
namespace workflows_domain

private def matchesEntry (checkName workflow : Str) (entry : draft_skip.DraftCheck) : Bool :=
  decide (checkName.val = entry.«name».val) &&
    match entry.workflow with
    | none => true
    | some origin => decide (origin.val = workflow.val)

private theorem matches_pair_spec (checkName workflow : Str) (entry : draft_skip.DraftCheck) :
    draft_skip.matches_pair checkName workflow entry.«name» entry.workflow = ok (matchesEntry checkName workflow entry) := by
  obtain ⟨knownName, knownWorkflow, policy⟩ := entry
  cases knownWorkflow <;> by_cases h : checkName.val = knownName.val <;>
    simp [draft_skip.matches_pair, Str.Insts.CoreCmpPartialEqStr.eq, matchesEntry, h, bind_ok]

private abbrev matcher :=
  draft_skip.is_registered.closure.Insts.CoreOpsFunctionFnMutTupleShared4DraftCheckBool

-- The iterator's Rust predicate is the extracted pair matcher. Induct over the slice contents
-- to show that short-circuiting returns exactly the same result as searching the whole table.
private theorem any_table (checkName workflow : Str) (entries : List draft_skip.DraftCheck) :
    ∃ consumed, WorkflowsPolicy.sliceAny matcher (checkName, workflow) entries =
      ok (entries.any (matchesEntry checkName workflow), consumed) := by
  induction entries with
  | nil => exact ⟨0, rfl⟩
  | cons entry rest ih =>
    obtain ⟨consumed, hRest⟩ := ih
    have hEntry :
        draft_skip.is_registered.closure.Insts.CoreOpsFunctionFnMutTupleShared4DraftCheckBool.call_mut
          (checkName, workflow) entry =
        (ok (matchesEntry checkName workflow entry, (checkName, workflow)) :
          Result (Bool × draft_skip.is_registered.closure)) := by
      change (do
        let matched ← draft_skip.matches_pair checkName workflow entry.«name» entry.workflow
        (ok (matched, (checkName, workflow)) : Result (Bool × draft_skip.is_registered.closure))) = _
      simp [matches_pair_spec, bind_tc_eq]
    cases h : matchesEntry checkName workflow entry with
    | false =>
      refine ⟨consumed + 1, ?_⟩
      simp only [WorkflowsPolicy.sliceAny, hEntry]
      rw [Aeneas.Std.bind_ok, h]
      simp [h, hRest]
    | true =>
      refine ⟨1, ?_⟩
      simp only [WorkflowsPolicy.sliceAny, hEntry]
      rw [Aeneas.Std.bind_ok, h]
      simp [h]

private def covers (checkName workflow : Str) (entry : draft_skip.DraftCheck) : Prop :=
  checkName.val = entry.«name».val ∧
    match entry.workflow with
    | none => True
    | some origin => origin.val = workflow.val

private theorem matches_iff_covers (checkName workflow : Str) (entry : draft_skip.DraftCheck) :
    matchesEntry checkName workflow entry = true ↔ covers checkName workflow entry := by
  cases h : entry.workflow <;> simp [matchesEntry, covers, h]

private theorem slice_iter_start (table : Slice draft_skip.DraftCheck) :
    core.slice.Slice.iter table = ok ⟨table, 0⟩ := rfl

private theorem lookup_result (checkName workflow : Str) (table : Slice draft_skip.DraftCheck) :
    draft_skip.is_registered checkName workflow table = ok (table.val.any (matchesEntry checkName workflow)) := by
  obtain ⟨consumed, h⟩ := any_table checkName workflow table.val
  simp [draft_skip.is_registered, slice_iter_start,
    core.slice.iter.Iter.Insts.CoreIterTraitsIteratorIteratorSharedAT.any, bind_ok, h]

/-- The extracted lookup succeeds exactly when a table row has the same name and permits the
candidate's workflow. A row with no workflow recognizes any origin. -/
theorem draft_skip_lookup_spec (checkName workflow : Str) (table : Slice draft_skip.DraftCheck) :
    draft_skip.is_registered checkName workflow table = ok true ↔
      ∃ entry ∈ table.val, covers checkName workflow entry := by
  simp [lookup_result, List.any_eq_true, matches_iff_covers]

/-- The inventory passes when the lookup for every candidate pair succeeds. -/
def draftSkipAccepts (table : Slice draft_skip.DraftCheck) : List (Str × Str) → Result Bool
  | [] => ok true
  | (checkName, workflow) :: rest => do
    let registered ← draft_skip.is_registered checkName workflow table
    if registered then draftSkipAccepts table rest else ok false

private theorem inventory_result (table : Slice draft_skip.DraftCheck) (checks : List (Str × Str)) :
    draftSkipAccepts table checks = ok (checks.all fun (checkName, workflow) =>
      table.val.any (matchesEntry checkName workflow)) := by
  induction checks with
  | nil => rfl
  | cons check rest ih =>
    obtain ⟨checkName, workflow⟩ := check
    cases h : table.val.any (matchesEntry checkName workflow) <;>
      simp [draftSkipAccepts, lookup_result, bind_ok, h, ih]

theorem draft_skip_inventory_accepts_iff (table : Slice draft_skip.DraftCheck) (checks : List (Str × Str)) :
    draftSkipAccepts table checks = ok true ↔
      ∀ check ∈ checks, ∃ entry ∈ table.val, covers check.1 check.2 entry := by
  simp [inventory_result, List.all_eq_true, List.any_eq_true, matches_iff_covers]

theorem draft_skip_inventory_rejects_missing (table : Slice draft_skip.DraftCheck) (checks : List (Str × Str))
    (missing : ∃ check ∈ checks, ¬ ∃ entry ∈ table.val, covers check.1 check.2 entry) :
    draftSkipAccepts table checks = ok false := by
  obtain ⟨check, mem, uncovered⟩ := missing
  have rejected : draftSkipAccepts table checks ≠ ok true :=
    fun accepted => uncovered ((draft_skip_inventory_accepts_iff table checks).mp accepted check mem)
  rw [inventory_result] at rejected ⊢
  cases h : checks.all _ with
  | false => rfl
  | true => exact (rejected (by rw [h])).elim

end workflows_domain
