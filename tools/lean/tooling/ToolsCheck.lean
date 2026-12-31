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

/-- Every path kind except product code and product records requires `check-tools`. -/
theorem non_product_path_requires_check_tools (k : PathKind)
    (h : k ≠ .ProductCrateCode ∧ k ≠ .ProductRecord) :
    path_requires_check_tools k = ok true := by
  cases k with
  | ProductCrateCode => exact False.elim (h.1 rfl)
  | ProductRecord => exact False.elim (h.2 rfl)
  | _ => rfl

/-- Combining any path but product code and records into any diff state forces `should_run_check_tools = ok true`. -/
theorem non_product_path_forces_run (e : EventKind) (s : DiffState) (k : PathKind)
    (h : k ≠ .ProductCrateCode ∧ k ≠ .ProductRecord) :
    (do let s' ← combine_path s k; should_run_check_tools ⟨e, false, s'⟩) = ok true := by
  cases k with
  | ProductCrateCode => exact False.elim (h.1 rfl)
  | ProductRecord => exact False.elim (h.2 rfl)
  | _ => cases s <;> cases e <;> simp [combine_path, path_requires_check_tools, should_run_check_tools]

/-- No later path, a product record included, clears a requirement that an earlier path or a failed diff set. -/
theorem required_diff_state_absorbs_every_path (e : EventKind) (s : DiffState) (k : PathKind)
    (h : s = .Unavailable ∨ s = .HasNonProductPath) :
    (do let s' ← combine_path s k; should_run_check_tools ⟨e, false, s'⟩) = ok true := by
  rcases h with rfl | rfl <;> cases e <;> cases k <;> simp [combine_path, should_run_check_tools]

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

/-- `joinedOf` in `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt`: a matrix that ended
well while its gate did not is a failure, and any other result of the matrix stays as it is. -/
theorem joined_outcome_spec (outcome gate : JobOutcome) :
    (outcome = .Success → gate ≠ .Success → joined_outcome outcome gate = ok .Failure) ∧
    (outcome ≠ .Success ∨ gate = .Success → joined_outcome outcome gate = ok outcome) := by
  cases outcome <;> cases gate <;> simp [joined_outcome]

/-- `acceptedIsWhole` in `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt`, for the
results that `check` reads: `check-tools` passes only when its matrix and its gate succeeded, or
when the diff did not select it and the matrix was skipped. -/
theorem joined_gate_pass_iff (tests lints outcome gate : JobOutcome) (tools_required : Bool) :
    (do let tools ← joined_outcome outcome gate
        check_gate_verdict tests lints tools_required tools) = ok .Pass ↔
      tests = .Success ∧
      lints = .Success ∧
      ((outcome = .Success ∧ gate = .Success) ∨ (tools_required = false ∧ outcome = .Skipped)) := by
  cases tests <;> cases lints <;> cases tools_required <;> cases outcome <;> cases gate <;>
    simp [joined_outcome, check_gate_verdict]

/-! ## Selection of `quint-pr-checks` (#2879)

The statements below translate `tools/xtask/specs/quint_pr_checks.qnt`. Each names the definition or
the law of that model that it states for the extracted Rust code. The model's strings are the
constructors here: `"no_quint_check_path"` is `NoQuintCheckPath`, and so on. -/

/-- `shouldRunQuintPrChecks`: the job runs iff the event is a pull request that is not
documentation-only and whose diff is not known to be free of Quint check inputs. -/
theorem should_run_quint_pr_checks_iff (e : EventKind) (docs_only : Bool) (d : QuintPrDiffState) :
    should_run_quint_pr_checks ⟨e, docs_only, d⟩ = ok true ↔
      e = .PullRequest ∧ docs_only = false ∧ d ≠ .NoQuintCheckPath := by
  cases e <;> cases docs_only <;> cases d <;> simp [should_run_quint_pr_checks]

/-- `shouldRunQuintPrChecks` is a total definition: the Rust decision returns a verdict on every input. -/
theorem should_run_quint_pr_checks_total (input : QuintPrChecksInput) :
    ∃ b, should_run_quint_pr_checks input = ok b := by
  obtain ⟨e, docs_only, d⟩ := input
  cases e <;> cases docs_only <;> cases d <;> exact ⟨_, rfl⟩

/-- `onlyPullRequestsRun`: every event other than a pull request skips the job. -/
theorem quint_pr_checks_skip_non_pr (e : EventKind) (docs_only : Bool) (d : QuintPrDiffState)
    (h : e ≠ .PullRequest) :
    should_run_quint_pr_checks ⟨e, docs_only, d⟩ = ok false := by
  cases e with
  | PullRequest => exact False.elim (h rfl)
  | _ => rfl

/-- `docsOnlySkips`: documentation-only changes skip the job. -/
theorem quint_pr_checks_skip_docs_only (e : EventKind) (d : QuintPrDiffState) :
    should_run_quint_pr_checks ⟨e, true, d⟩ = ok false := by
  cases e <;> rfl

/-- `unknownDiffRuns`: an unavailable or empty diff runs the job on a non-documentation pull request. -/
theorem quint_pr_checks_fail_closed :
    should_run_quint_pr_checks ⟨.PullRequest, false, .Unavailable⟩ = ok true ∧
    should_run_quint_pr_checks ⟨.PullRequest, false, .Empty⟩ = ok true :=
  ⟨rfl, rfl⟩

/-- `exactlyRequiringKindsRequire`: exactly the unmatched paths do not require the job. -/
theorem path_requires_quint_pr_checks_iff (k : QuintPrPathKind) :
    path_requires_quint_pr_checks k = ok true ↔ k ≠ .Other := by
  cases k <;> simp [path_requires_quint_pr_checks]

/-- `exactlyRequiringKindsRequire` at `"invalid_path"`: an empty, absolute, or `..` path requires the job. -/
theorem invalid_path_requires_quint_pr_checks :
    path_requires_quint_pr_checks .InvalidPath = ok true := rfl

/-- `absorbingDiffs`: `Unavailable` and `HasQuintCheckPath` absorb every further path. -/
theorem combine_quint_pr_path_absorbing (k : QuintPrPathKind) :
    combine_quint_pr_path .Unavailable k = ok .Unavailable ∧
    combine_quint_pr_path .HasQuintCheckPath k = ok .HasQuintCheckPath :=
  ⟨rfl, rfl⟩

/-- `requiringPathMarksDiff`: a requiring path moves every available diff to `HasQuintCheckPath`. -/
theorem combine_quint_pr_path_requiring (s : QuintPrDiffState) (k : QuintPrPathKind)
    (hs : s ≠ .Unavailable) (hk : k ≠ .Other) :
    combine_quint_pr_path s k = ok .HasQuintCheckPath := by
  cases s <;> cases k <;> simp_all [combine_quint_pr_path, path_requires_quint_pr_checks]

/-- `otherPathMarksDiff`: an unmatched path moves an empty or unmatched diff to `NoQuintCheckPath`. -/
theorem combine_quint_pr_path_other :
    combine_quint_pr_path .Empty .Other = ok .NoQuintCheckPath ∧
    combine_quint_pr_path .NoQuintCheckPath .Other = ok .NoQuintCheckPath := by
  constructor <;> simp [combine_quint_pr_path, path_requires_quint_pr_checks]

/-- `requiringPathRuns`: any requiring path makes a non-documentation pull request run the job, from
any diff state. -/
theorem requiring_path_forces_quint_pr_checks (s : QuintPrDiffState) (k : QuintPrPathKind)
    (h : k ≠ .Other) :
    (do let s' ← combine_quint_pr_path s k
        should_run_quint_pr_checks ⟨.PullRequest, false, s'⟩) = ok true := by
  cases s <;> cases k <;>
    simp_all [combine_quint_pr_path, path_requires_quint_pr_checks, should_run_quint_pr_checks]

/-- `foldMonotoneFromNonEmpty`: once a non-empty diff requires the job, no further path cancels it. -/
theorem combine_quint_pr_path_monotone (s : QuintPrDiffState) (k : QuintPrPathKind)
    (hs : s ≠ .Empty)
    (h : should_run_quint_pr_checks ⟨.PullRequest, false, s⟩ = ok true) :
    (do let s' ← combine_quint_pr_path s k
        should_run_quint_pr_checks ⟨.PullRequest, false, s'⟩) = ok true := by
  cases s <;> simp_all [combine_quint_pr_path, should_run_quint_pr_checks]

end tools_check_domain
