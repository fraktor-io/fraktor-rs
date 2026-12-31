// SPDX-License-Identifier: Apache-2.0
use super::CheckEnd;

/// What a Draft head shows about the workflows that promotion requires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DraftEvidence {
  /// Main PR CI, by `draft_workflow_end`.
  pub main: CheckEnd,
  /// Lean Verify, by `draft_workflow_end`.
  pub lean: CheckEnd,
  /// Docs CI, by `draft_workflow_end`.
  pub docs: CheckEnd,
  /// `Bug PR MBT evidence` passed. This workflow runs on a Draft too.
  pub bug_passed: bool,
  /// The code jobs or `docs-check` of Main PR CI passed.
  pub route_passed: bool,
}
