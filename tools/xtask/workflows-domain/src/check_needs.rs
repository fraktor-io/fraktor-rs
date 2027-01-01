// SPDX-License-Identifier: Apache-2.0
//! The jobs whose success `check` of `ci.yml` requires itself. `check` also runs after one of them
//! failed or never ran, so nothing else keeps a red run from passing. Proved in
//! `tools/lean/tooling/WorkflowsPolicy/CheckNeeds.lean`.

use crate::short_checks::StepOutcome;

/// How each job ended. GitHub names the results of a job as it names the outcomes of a step, and a
/// job that `needs` does not name is `Missing`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckNeeds {
  /// `check-tests-workspace`, which succeeds only when every shard did.
  pub shards:      StepOutcome,
  pub loom:        StepOutcome,
  pub tests:       StepOutcome,
  pub lints:       StepOutcome,
  pub lints_build: StepOutcome,
}

/// One of these jobs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckNeed {
  Shards,
  Loom,
  Tests,
  Lints,
  LintsBuild,
}

impl CheckNeed {
  /// The name of the job in `ci.yml`.
  pub const fn job(self) -> &'static str {
    match self {
      | Self::Shards => "check-tests-workspace",
      | Self::Loom => "check-loom",
      | Self::Tests => "check-tests",
      | Self::Lints => "check-lints",
      | Self::LintsBuild => "check-lints-build",
    }
  }
}

fn succeeded(outcome: StepOutcome) -> bool {
  matches!(outcome, StepOutcome::Success)
}

/// The first job that did not succeed. `check` passes only when there is none.
pub fn unmet_need(needs: CheckNeeds) -> Option<CheckNeed> {
  if !succeeded(needs.shards) {
    Some(CheckNeed::Shards)
  } else if !succeeded(needs.loom) {
    Some(CheckNeed::Loom)
  } else if !succeeded(needs.tests) {
    Some(CheckNeed::Tests)
  } else if !succeeded(needs.lints) {
    Some(CheckNeed::Lints)
  } else if !succeeded(needs.lints_build) {
    Some(CheckNeed::LintsBuild)
  } else {
    None
  }
}
