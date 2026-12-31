// SPDX-License-Identifier: Apache-2.0
//! Pure skipped-check workflow-origin, cardinality, and route rules for Draft Ready.

mod check_end;
mod ci_success_tag_kind;
mod draft_evidence;
mod route_job_kind;
mod workflow_origin_counts;

pub use check_end::CheckEnd;
pub use ci_success_tag_kind::CiSuccessTagKind;
pub use draft_evidence::DraftEvidence;
pub use route_job_kind::RouteJobKind;
pub use workflow_origin_counts::WorkflowOriginCounts;

/// Whether a skipped `Veil spec checks` check-run group is allowed.
///
/// Only non-empty groups whose runs all originate from `Lean Verify` are allowed.
pub fn allow_veil_spec_skip(counts: WorkflowOriginCounts) -> bool {
  counts.lean_verify > 0 && counts.pr_readiness_tests == 0 && counts.other == 0
}

/// Whether a skipped CI Success tag check-run group is allowed.
///
/// - `CiSuccessTagKind::Unexpanded` (`CI Success tag #${{ github.event.pull_request.number }}`)
///   is allowed on both Draft and Ready PRs when non-empty, backed only by trusted workflows
///   (`Lean Verify` and/or `PR readiness tests`), with at most one run from each workflow.
/// - `CiSuccessTagKind::Expanded` (`CI Success tag #<N>`) is allowed only on Draft PRs (`!ready`),
///   must be non-empty, and must be homogeneous (all runs from `Lean Verify` or all runs from
///   `PR readiness tests`, never mixed or from another workflow).
pub fn allow_ci_success_tag_skip(kind: CiSuccessTagKind, ready: bool, counts: WorkflowOriginCounts) -> bool {
  if counts.other == 0 {
    match kind {
      | CiSuccessTagKind::Unexpanded => {
        if counts.lean_verify <= 1 && counts.pr_readiness_tests <= 1 {
          counts.lean_verify > 0 || counts.pr_readiness_tests > 0
        } else {
          false
        }
      },
      | CiSuccessTagKind::Expanded => {
        if ready {
          false
        } else if counts.lean_verify > 0 {
          counts.pr_readiness_tests == 0
        } else {
          counts.pr_readiness_tests > 0
        }
      },
    }
  } else {
    false
  }
}

/// Whether a skipped check that runs on one route alone is allowed.
///
/// A check of the code route is allowed only when documentation passed, and the check of the
/// documentation route only when code passed. A head that passed neither never skips one of them.
pub fn allow_route_skip(kind: RouteJobKind, docs_passed: bool, code_passed: bool) -> bool {
  match kind {
    | RouteJobKind::CodeJob | RouteJobKind::FastGatesAislop => docs_passed,
    | RouteJobKind::DocsCheck => code_passed,
  }
}

/// How one required workflow ended on a Draft head, by its gate and its first job.
///
/// A Draft skips every job of Main PR CI, Lean Verify and Docs CI, so both checks say so. A gate
/// that was skipped beside a first job that ran shows a run that somebody stopped.
pub fn draft_workflow_end(gate: CheckEnd, first_job: CheckEnd) -> CheckEnd {
  match (gate, first_job) {
    | (CheckEnd::Passed, CheckEnd::Passed) => CheckEnd::Passed,
    | (CheckEnd::Skipped, CheckEnd::Skipped) => CheckEnd::Skipped,
    | _ => CheckEnd::Unsettled,
  }
}

/// Whether the required workflows allow the promotion of a Draft.
///
/// `Bug PR MBT` must have passed. Each other workflow either skipped the Draft or passed, and a
/// Main PR CI that ran needs its code jobs or `docs-check` as well.
pub fn draft_evidence_allows(evidence: DraftEvidence) -> bool {
  let main_ok = match evidence.main {
    | CheckEnd::Passed => evidence.route_passed,
    | CheckEnd::Skipped => true,
    | CheckEnd::Unsettled => false,
  };
  main_ok
    && !matches!(evidence.lean, CheckEnd::Unsettled)
    && !matches!(evidence.docs, CheckEnd::Unsettled)
    && evidence.bug_passed
}
