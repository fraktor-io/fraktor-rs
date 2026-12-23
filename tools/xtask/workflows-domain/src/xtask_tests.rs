// SPDX-License-Identifier: Apache-2.0
//! Which required step runs one test target of a member of the `tools/xtask` workspace (#1805).
//! Modelled in `tools/xtask/specs/xtask_tests.qnt` and proved in
//! `tools/lean/tooling/XtaskTestsPolicy.lean`.
//!
//! `tools/xtask/Cargo.toml` is a workspace whose root package is `workflow-verify` and which
//! has no `default-members`, so a bare `cargo test` there tests the root package only. Any other
//! member's target runs only when a `cargo test` line of a required step runs it, when the root
//! package runs its file as a `[[test]]`, or when a reviewed command in another gate runs it.

/// Facts observed about one test target of a `tools/xtask` workspace member.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct XtaskTestTarget {
  /// The root package `workflow-verify` has a `[[test]]` with the same file, which the bare
  /// `cargo test` of the step runs.
  pub root:      bool,
  /// A `cargo test` line of the step, resolved to the targets it runs, runs this target.
  pub named:     bool,
  /// A reviewed command in another required gate runs this target.
  pub elsewhere: bool,
}

/// How a required step runs the target, or that none does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum XtaskTestRun {
  /// A resolved `cargo test` line of the step runs the target.
  Named,
  /// The step's bare `cargo test` runs the root package's copy of the target.
  Root,
  /// A reviewed command in another required gate runs it.
  Elsewhere,
  /// No required step runs it, so its regressions fail no check.
  Unrun,
}

/// Names the first way, in the order named, root, elsewhere, that a required step runs the target.
pub fn xtask_test_run(target: &XtaskTestTarget) -> XtaskTestRun {
  if target.named {
    XtaskTestRun::Named
  } else if target.root {
    XtaskTestRun::Root
  } else if target.elsewhere {
    XtaskTestRun::Elsewhere
  } else {
    XtaskTestRun::Unrun
  }
}

impl XtaskTestRun {
  /// The code the Quint spec names for this verdict.
  pub fn code(self) -> &'static str {
    match self {
      | XtaskTestRun::Named => "named",
      | XtaskTestRun::Root => "root",
      | XtaskTestRun::Elsewhere => "elsewhere",
      | XtaskTestRun::Unrun => "unrun",
    }
  }
}

/// Where a `Cargo.toml` found by scanning `tools/xtask` lies, by the names of the directories above
/// it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ManifestPlace {
  /// A directory above it is named `tests`: the manifest is an input of a test, such as a fixture.
  pub in_tests:  bool,
  /// A directory above it is named `target`: the manifest is a build output.
  pub in_target: bool,
}

/// Whether the workspace of a found manifest counts: every manifest outside `tests` and `target`
/// directories does, so a new workspace there must run in a required step.
pub fn counts_manifest(place: &ManifestPlace) -> bool {
  !place.in_tests && !place.in_target
}
