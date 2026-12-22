-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

open Aeneas Aeneas.Std Result
namespace workflows_domain

private abbrev strEq := core.cmp.PartialEqShared Str.Insts.CoreCmpPartialEqStr
private abbrev strCopy := Shared0T.Insts.CoreMarkerCopy Str

private theorem str_eq_result (left right : Str) :
    Str.Insts.CoreCmpPartialEqStr.eq left right = ok (decide (left.val = right.val)) := rfl

/-- An optional row covers a check name and either a specific workflow or every workflow. -/
def covers (checkName workflow : Str) (entry : draft_skip.RegisteredCheck Str) : Prop :=
  checkName.val = entry.«name».val ∧
    match entry.workflow with
    | none => True
    | some origin => origin.val = workflow.val

private def matchesEntry (checkName workflow : Str) (entry : draft_skip.RegisteredCheck Str) : Bool :=
  decide (checkName.val = entry.«name».val) &&
    match entry.workflow with
    | none => true
    | some origin => decide (origin.val = workflow.val)

private theorem matches_iff_covers (checkName workflow : Str) (entry : draft_skip.RegisteredCheck Str) :
    matchesEntry checkName workflow entry = true ↔ covers checkName workflow entry := by
  cases h : entry.workflow <;> simp [matchesEntry, covers, h]

private theorem matches_pair_result (checkName workflow : Str) (entry : draft_skip.RegisteredCheck Str) :
    draft_skip.matches_pair strEq checkName workflow entry = ok (matchesEntry checkName workflow entry) := by
  obtain ⟨knownName, knownWorkflow, policy⟩ := entry
  cases knownWorkflow <;> by_cases h : checkName.val = knownName.val <;>
    simp [draft_skip.matches_pair, str_eq_result, matchesEntry, h, bind_ok]

-- Each lookup advances through the slice after a nonmatching row. Induction over the remaining
-- length gives the result of searching the corresponding list suffix in order.
private theorem optional_loop_spec (checkName workflow : Str) (entries : Slice (draft_skip.RegisteredCheck Str))
    (index : Usize) :
    draft_skip.is_registered_loop strEq checkName workflow entries index
      ⦃ found => found = (entries.val.drop index.val).any (matchesEntry checkName workflow) ⦄ := by
  unfold draft_skip.is_registered_loop
  dsimp only
  split
  · have inBounds : index.val < entries.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds, List.any_cons]
    step as ⟨entry, hentry⟩
    rw [← hentry, matches_pair_result]
    cases h : matchesEntry checkName workflow entry
    · simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, Bool.false_or]
      step as ⟨next, hnext⟩
      simpa [hnext] using optional_loop_spec checkName workflow entries next
    · simp [bind_ok, WP.spec_ok]
  · have exhausted : entries.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by entries.length - index.val
decreasing_by scalar_decr_tac

private def requiredIdentity (candidate : draft_skip.SkipCandidate Str) (row : draft_skip.RequiredCheck Str) : Bool :=
  decide (candidate.name.val = row.«name».val) && decide (candidate.workflow.val = row.workflow.val)

/-- The reviewed guard requires the exact condition string and may require an absent dependency key. -/
def reviewedGuard (candidate : draft_skip.SkipCandidate Str) (guard : Option (draft_skip.RequiredGuard Str)) : Bool :=
  match candidate.condition, guard with
  | some condition, some rule =>
    decide (condition.val = rule.condition.val) && (rule.allows_needs || !candidate.has_needs)
  | _, _ => false

private theorem guard_matches_result (candidate : draft_skip.SkipCandidate Str)
    (guard : Option (draft_skip.RequiredGuard Str)) :
    draft_skip.guard_matches strEq candidate.condition candidate.has_needs guard =
      ok (reviewedGuard candidate guard) := by
  cases guard with
  | none => cases hc : candidate.condition <;> simp [draft_skip.guard_matches, reviewedGuard, hc]
  | some guard =>
    cases hc : candidate.condition with
    | none => simp [draft_skip.guard_matches, reviewedGuard, hc]
    | some condition =>
      by_cases h : condition.val = guard.condition.val <;> cases ha : guard.allows_needs <;>
        simp [draft_skip.guard_matches, str_eq_result, reviewedGuard, hc, h, ha, bind_ok]

private def requiredDecision (candidate : draft_skip.SkipCandidate Str)
    (entries : List (draft_skip.RequiredCheck Str)) : Option Bool :=
  entries.findSome? fun row =>
    if requiredIdentity candidate row then some (reviewedGuard candidate row.guard) else none

private theorem required_loop_spec (candidate : draft_skip.SkipCandidate Str)
    (entries : Slice (draft_skip.RequiredCheck Str)) (index : Usize) :
    draft_skip.required_guard_matches_loop strEq candidate entries index
      ⦃ found => found = requiredDecision candidate (entries.val.drop index.val) ⦄ := by
  unfold draft_skip.required_guard_matches_loop
  dsimp only
  split
  · have inBounds : index.val < entries.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨row, hrow⟩
    rw [← hrow]
    by_cases hName : candidate.name.val = row.«name».val
    · by_cases hWorkflow : candidate.workflow.val = row.workflow.val
      · simp [str_eq_result, bind_ok, hName, hWorkflow, guard_matches_result, requiredDecision, requiredIdentity,
          WP.spec_ok]
      · simp [str_eq_result, bind_ok, hName, hWorkflow, requiredDecision, requiredIdentity]
        step as ⟨next, hnext⟩
        simpa [hnext, hName, requiredDecision, requiredIdentity] using required_loop_spec candidate entries next
    · simp [str_eq_result, bind_ok, hName, requiredDecision, requiredIdentity]
      step as ⟨next, hnext⟩
      simpa [hnext, requiredDecision, requiredIdentity] using required_loop_spec candidate entries next
  · have exhausted : entries.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, requiredDecision, WP.spec_ok]
termination_by entries.length - index.val
decreasing_by all_goals scalar_decr_tac

/-- Required rows take precedence. Each potentially skipped candidate has either no issue,
a missing identity, or a change to a required job's reviewed guard. -/
def expectedIssue (required : List (draft_skip.RequiredCheck Str))
    (checks : List (draft_skip.RegisteredCheck Str)) (candidate : draft_skip.SkipCandidate Str) :
    Option draft_skip.InventoryIssue :=
  match requiredDecision candidate required with
  | some true => none
  | some false => some .RequiredMaySkip
  | none =>
    if checks.any (matchesEntry candidate.name candidate.workflow) then none else some .Unregistered

private theorem candidate_issue_spec (candidate : draft_skip.SkipCandidate Str)
    (required : Slice (draft_skip.RequiredCheck Str)) (checks : Slice (draft_skip.RegisteredCheck Str)) :
    draft_skip.candidate_issue strCopy strEq candidate required checks
      ⦃ result => result = expectedIssue required.val checks.val candidate ⦄ := by
  unfold draft_skip.candidate_issue draft_skip.required_guard_matches
  step with required_loop_spec as ⟨result, hresult⟩
  simp only [List.drop_zero] at hresult
  unfold expectedIssue
  rw [← hresult]
  cases result with
  | none =>
    unfold draft_skip.is_registered
    step with optional_loop_spec as ⟨found, hfound⟩
    simp only [List.drop_zero] at hfound
    cases found <;> simp [← hfound, WP.spec_ok]
  | some matched => cases matched <;> simp [WP.spec_ok]

/-- The specification reports each rejected check together with its identifier, in input order. -/
def expectedIssues {Id : Type} (required : List (draft_skip.RequiredCheck Str))
    (checks : List (draft_skip.RegisteredCheck Str)) (candidates : List (Id × draft_skip.SkipCandidate Str)) :
    List (Id × draft_skip.InventoryIssue) :=
  candidates.filterMap fun (id, candidate) =>
    (expectedIssue required checks candidate).map fun issue => (id, issue)

-- The accumulator contains at most one issue per visited candidate, so each push fits.
-- The loop appends the exact findings of the unvisited suffix, preserving order.
private theorem inventory_loop_spec {Id : Type} (candidates : Slice (Id × draft_skip.SkipCandidate Str))
    (required : Slice (draft_skip.RequiredCheck Str)) (checks : Slice (draft_skip.RegisteredCheck Str))
    (issues : alloc.vec.Vec (Id × draft_skip.InventoryIssue)) (index : Usize)
    (bounded : issues.val.length ≤ index.val) :
    draft_skip.scan_inventory_loop strCopy strEq candidates required checks issues index
      ⦃ result => result.val = issues.val ++ expectedIssues required.val checks.val
        (candidates.val.drop index.val) ⦄ := by
  unfold draft_skip.scan_inventory_loop
  dsimp only
  split
  · have inBounds : index.val < candidates.val.length := by scalar_tac
    have room : issues.val.length < Usize.max := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds]
    step as ⟨entry, hentry⟩
    rw [← hentry]
    obtain ⟨id, candidate⟩ := entry
    step with candidate_issue_spec as ⟨issue, hissue⟩
    unfold expectedIssues
    rw [List.filterMap_cons]
    dsimp only
    rw [← hissue]
    cases issue with
    | none =>
      simp only [Option.map_none, bind_ok]
      step as ⟨next, hnext⟩
      have boundedNext : issues.val.length ≤ next.val := by scalar_tac
      simpa [hnext, expectedIssues] using inventory_loop_spec candidates required checks issues next boundedNext
    | some fault =>
      simp only [Option.map_some]
      step as ⟨added, hadded⟩
      step as ⟨next, hnext⟩
      have boundedNext : added.val.length ≤ next.val := by
        simp [hadded, hnext, Nat.add_le_add_right bounded 1]
      simpa [hadded, hnext, expectedIssues, List.append_assoc] using
        inventory_loop_spec candidates required checks added next boundedNext
  · have exhausted : candidates.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, expectedIssues, WP.spec_ok]
termination_by candidates.length - index.val
decreasing_by all_goals scalar_decr_tac

theorem draft_skip_lookup_spec (checkName workflow : Str) (table : Slice (draft_skip.RegisteredCheck Str)) :
    draft_skip.is_registered strCopy strEq checkName workflow table
      ⦃ found => found = true ↔ ∃ entry ∈ table.val, covers checkName workflow entry ⦄ := by
  unfold draft_skip.is_registered
  apply WP.spec_mono (optional_loop_spec checkName workflow table 0#usize)
  intro found hfound
  simp [hfound, List.any_eq_true, matches_iff_covers]

/-- The extracted inventory returns the exact ordered list of violations. -/
theorem draft_skip_inventory_spec {Id : Type} (idCopy : core.marker.Copy Id)
    (candidates : Slice (Id × draft_skip.SkipCandidate Str))
    (required : Slice (draft_skip.RequiredCheck Str)) (checks : Slice (draft_skip.RegisteredCheck Str)) :
    draft_skip.inventory_issues idCopy candidates required checks
      ⦃ result => result.val = expectedIssues required.val checks.val candidates.val ⦄ := by
  unfold draft_skip.inventory_issues draft_skip.scan_inventory
  apply WP.spec_mono (inventory_loop_spec candidates required checks (alloc.vec.Vec.new _) 0#usize (by simp [alloc.vec.Vec.new]))
  intro result hresult
  simpa [alloc.vec.Vec.new] using hresult

theorem draft_skip_inventory_accepts_iff {Id : Type} (idCopy : core.marker.Copy Id)
    (candidates : Slice (Id × draft_skip.SkipCandidate Str))
    (required : Slice (draft_skip.RequiredCheck Str)) (checks : Slice (draft_skip.RegisteredCheck Str)) :
    draft_skip.inventory_issues idCopy candidates required checks
      ⦃ result => result.val = [] ↔
        ∀ candidate ∈ candidates.val, expectedIssue required.val checks.val candidate.2 = none ⦄ := by
  apply WP.spec_mono (draft_skip_inventory_spec idCopy candidates required checks)
  intro result hresult
  simp [hresult, expectedIssues, List.filterMap_eq_nil_iff]

theorem draft_skip_inventory_reports_issue {Id : Type} (idCopy : core.marker.Copy Id)
    (candidates : Slice (Id × draft_skip.SkipCandidate Str))
    (required : Slice (draft_skip.RequiredCheck Str)) (checks : Slice (draft_skip.RegisteredCheck Str))
    (entry : Id × draft_skip.SkipCandidate Str) (mem : entry ∈ candidates.val)
    (issue : draft_skip.InventoryIssue) (found : expectedIssue required.val checks.val entry.2 = some issue) :
    draft_skip.inventory_issues idCopy candidates required checks
      ⦃ result => (entry.1, issue) ∈ result.val ⦄ := by
  apply WP.spec_mono (draft_skip_inventory_spec idCopy candidates required checks)
  intro result hresult
  rw [hresult, expectedIssues, List.mem_filterMap]
  exact ⟨entry, mem, by simp [found]⟩

end workflows_domain
