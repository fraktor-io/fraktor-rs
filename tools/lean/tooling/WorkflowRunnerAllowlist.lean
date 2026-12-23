-- SPDX-License-Identifier: Apache-2.0
import Aeneas
import WorkflowRunnerAllowlist.Funs

open Aeneas Aeneas.Std Result

namespace workflows_domain

/-- Only the four explicit GitHub-hosted runner labels are accepted by `is_hosted_runner_label` (#1814). -/
theorem hosted_label_iff (label : runner_allowlist.HostedRunnerLabel) :
    runner_allowlist.is_hosted_runner_label label = ok true ↔ label ≠ .Other := by
  cases label <;> simp [runner_allowlist.is_hosted_runner_label]

/-- Once any matrix entry is non-hosted, `fold_matrix_label` stays false for every subsequent label (#1814). -/
theorem fold_matrix_label_preserves_false (label : runner_allowlist.HostedRunnerLabel) :
    runner_allowlist.fold_matrix_label false label = ok false := by
  cases label <;> rfl

/-- Folding a non-hosted label always produces false (#1814). -/
theorem fold_matrix_label_rejects_other (acc : Bool) :
    runner_allowlist.fold_matrix_label acc .Other = ok false := by
  cases acc <;> rfl

/-- Literal runner labels are allowed iff they are one of the four GitHub-hosted labels (#1814). -/
theorem verdict_literal_value (label : runner_allowlist.HostedRunnerLabel) :
    runner_allowlist.runner_allowlist_verdict (.Literal label) =
      ok (match label with
          | .Other => .Rejected
          | _ => .Allowed) := by
  cases label <;>
    simp [runner_allowlist.runner_allowlist_verdict, runner_allowlist.is_hosted_runner_label, bind_ok]

/-- Any non-hosted literal label (such as `fraktor-pr` or `fraktor-mq`) is rejected (#1814). -/
theorem verdict_literal_other_rejected :
    runner_allowlist.runner_allowlist_verdict (.Literal .Other) = ok .Rejected :=
  verdict_literal_value .Other

/-- Any unresolved runner shape (label arrays, dynamic matrices, unknown expressions, missing `runs-on`) is rejected (#1814). -/
theorem verdict_unresolved_rejected :
    runner_allowlist.runner_allowlist_verdict .Unresolved = ok .Rejected := by
  rfl

/-- Matrix runners are allowed iff the expansion is non-empty and every expanded label is hosted (#1814). -/
theorem verdict_matrix_requires_non_empty_all_hosted (non_empty all_hosted : Bool) :
    runner_allowlist.runner_allowlist_verdict (.Matrix non_empty all_hosted) = ok .Allowed ↔
      non_empty = true ∧ all_hosted = true := by
  cases non_empty <;> cases all_hosted <;> simp [runner_allowlist.runner_allowlist_verdict]

/-- Complete characterization of `runner_allowlist_verdict`: a job passes the allowlist iff it is a
reusable workflow call, one of the four GitHub-hosted literals, or a non-empty all-hosted matrix (#1814). -/
theorem verdict_allowed_iff (shape : runner_allowlist.JobRunnerShape) :
    runner_allowlist.runner_allowlist_verdict shape = ok .Allowed ↔
      shape = .ReusableWorkflow ∨
      shape = .Literal .UbuntuLatest ∨
      shape = .Literal .Ubuntu2404 ∨
      shape = .Literal .WindowsLatest ∨
      shape = .Literal .MacosLatest ∨
      shape = .Matrix true true := by
  cases shape with
  | ReusableWorkflow => simp [runner_allowlist.runner_allowlist_verdict]
  | Literal label =>
    rw [verdict_literal_value]
    cases label <;> simp
  | Matrix non_empty all_hosted =>
    cases non_empty <;> cases all_hosted <;> simp [runner_allowlist.runner_allowlist_verdict]
  | Unresolved => simp [runner_allowlist.runner_allowlist_verdict]

end workflows_domain
