// SPDX-License-Identifier: Apache-2.0

/// Per-workflow check-run counts for a single skipped check-name group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkflowOriginCounts {
  /// Runs originating from the `Lean Verify` workflow on a `pull_request` event.
  pub lean_verify: u32,
  /// Runs originating from the `PR readiness tests` workflow on a `pull_request` event.
  pub pr_readiness_tests: u32,
  /// Runs originating from any other workflow or non-Actions / non-PR check suite.
  pub other: u32,
}
