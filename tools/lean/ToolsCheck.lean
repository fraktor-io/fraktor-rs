-- SPDX-License-Identifier: Apache-2.0
import ToolsCheck.Funs

open Aeneas Aeneas.Std Result
namespace tools_check_domain

/-- Fail-closed: an unavailable diff always forces `check-tools` to run when not `docs_only`. -/
theorem fail_closed_unavailable (e : EventKind) :
    should_run_check_tools ⟨e, false, .Unavailable⟩ = ok true := by
  cases e <;> rfl

/-- Fail-closed: an empty diff always forces `check-tools` to run when not `docs_only`. -/
theorem fail_closed_empty (e : EventKind) :
    should_run_check_tools ⟨e, false, .Empty⟩ = ok true := by
  cases e <;> rfl

/-- Hourly `schedule` runs unconditionally execute `check-tools`, regardless of `docs_only`. -/
theorem schedule_always_runs (docs_only : Bool) (d : DiffState) :
    should_run_check_tools ⟨.Schedule, docs_only, d⟩ = ok true := by
  cases docs_only <;> cases d <;> rfl

/-- `workflow_dispatch` runs unconditionally execute `check-tools`, regardless of `docs_only`. -/
theorem workflow_dispatch_always_runs (docs_only : Bool) (d : DiffState) :
    should_run_check_tools ⟨.WorkflowDispatch, docs_only, d⟩ = ok true := by
  cases docs_only <;> cases d <;> rfl

/-- Documentation-only pull requests and merge groups skip `check-tools` (handled by `docs-check`). -/
theorem docs_only_skips (d : DiffState) :
    should_run_check_tools ⟨.PullRequest, true, d⟩ = ok false ∧
    should_run_check_tools ⟨.MergeGroup, true, d⟩ = ok false := by
  constructor <;> cases d <;> rfl

/-- Product-code-only PRs and merge groups skip `check-tools`. -/
theorem product_code_only_skips_pr_and_mq :
    should_run_check_tools ⟨.PullRequest, false, .ProductCodeOnly⟩ = ok false ∧
    should_run_check_tools ⟨.MergeGroup, false, .ProductCodeOnly⟩ = ok false :=
  ⟨rfl, rfl⟩

/-- Every non-product path kind requires `check-tools`. -/
theorem non_product_path_requires_check_tools (k : PathKind) (h : k ≠ .ProductCrateCode) :
    path_requires_check_tools k = ok true := by
  cases k with
  | ProductCrateCode => exact False.elim (h rfl)
  | _ => rfl

/-- Combining any non-product path into any diff state forces `should_run_check_tools = ok true`. -/
theorem non_product_path_forces_run (e : EventKind) (s : DiffState) (k : PathKind)
    (h : k ≠ .ProductCrateCode) :
    (do let s' ← combine_path s k; should_run_check_tools ⟨e, false, s'⟩) = ok true := by
  cases k with
  | ProductCrateCode => exact False.elim (h rfl)
  | _ => cases s <;> cases e <;> simp [combine_path, path_requires_check_tools, should_run_check_tools]

/-- Gate soundness: when `check-tools` is required, a skipped `check-tools` never passes (#2477). -/
theorem gate_rejects_skipped_when_required (tests lints : JobOutcome) :
    check_gate_verdict tests lints true .Skipped = ok .Fail := by
  cases tests <;> cases lints <;> simp [check_gate_verdict]

/-- Gate soundness: when `check-tools` is required, a failed or cancelled `check-tools` never passes. -/
theorem gate_rejects_failed_or_cancelled_when_required (tests lints : JobOutcome) :
    check_gate_verdict tests lints true .Failure = ok .Fail ∧
    check_gate_verdict tests lints true .Cancelled = ok .Fail := by
  constructor <;> cases tests <;> cases lints <;> simp [check_gate_verdict]

/-- Gate soundness: when `check-tools` is legitimately skipped, `check` passes without requiring it. -/
theorem gate_passes_skipped_when_not_required :
    check_gate_verdict .Success .Success false .Skipped = ok .Pass := by
  simp [check_gate_verdict]

/-- Gate soundness: even when `check-tools` is not required, a failed or cancelled run fails the gate. -/
theorem gate_rejects_failed_or_cancelled_when_not_required (tests lints : JobOutcome) :
    check_gate_verdict tests lints false .Failure = ok .Fail ∧
    check_gate_verdict tests lints false .Cancelled = ok .Fail := by
  constructor <;> cases tests <;> cases lints <;> simp [check_gate_verdict]

/-- Exact characterization of when `check_gate_verdict` returns `Pass`. -/
theorem gate_pass_iff (tests lints tools : JobOutcome) (tools_required : Bool) :
    check_gate_verdict tests lints tools_required tools = ok .Pass ↔
      tests = .Success ∧
      lints = .Success ∧
      (tools = .Success ∨ (tools_required = false ∧ tools = .Skipped)) := by
  cases tests <;> cases lints <;> cases tools_required <;> cases tools <;>
    simp [check_gate_verdict]

end tools_check_domain
