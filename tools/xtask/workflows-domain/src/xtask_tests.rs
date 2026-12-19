// SPDX-License-Identifier: Apache-2.0
//! Which required step runs one test target of a member of the `tools/xtask` workspace (#1805).
//! Modelled in `tools/xtask/specs/xtask_tests.qnt` and proved in `tools/lean/WorkflowsPolicy.lean`.
//!
//! `tools/xtask/Cargo.toml` is a workspace whose root package is `workflow-verify` and which
//! has no `default-members`, so a bare `cargo test` there tests the root package only. Any other
//! member's target runs only when a `cargo test` line of the `Workflow replays` step runs it, when
//! the root package runs its file as a `[[test]]`, or when a reviewed command in
//! `contract::XTASK_TESTS_ELSEWHERE` runs it.

/// What `xtask xtask-tests` reads about one target from the manifests, the `Workflow replays` step
/// and `contract::XTASK_TESTS_ELSEWHERE`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct XtaskTestTarget {
  /// The root package `workflow-verify` has a `[[test]]` with the same file, which the bare
  /// `cargo test` of the step runs.
  pub root:      bool,
  /// A `cargo test` line of the step, resolved to the targets it runs, runs this target.
  pub named:     bool,
  /// The command `contract::XTASK_TESTS_ELSEWHERE` lists for this target is in its file.
  pub elsewhere: bool,
}

/// How a required step runs the target, or that none does.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum XtaskTestRun {
  /// A resolved `cargo test` line of the step runs the target.
  Named,
  /// The step's bare `cargo test` runs the root package's copy of the target.
  Root,
  /// The reviewed command in `contract::XTASK_TESTS_ELSEWHERE` runs it.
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
  /// The code `xtask xtask-tests` prints and the Quint spec names.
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

/// What `xtask xtask-tests` reads about the `cargo clippy` lines of the required steps for one
/// package (#1810).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LintFacts {
  /// A resolved `cargo clippy` line selects the package.
  pub selected: bool,
  /// One such line lints every target of the package (`--all-targets`) and denies warnings (`-- -D
  /// warnings`).
  pub full:     bool,
}

/// How a required step lints one package.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lint {
  /// A line lints every target with warnings denied.
  Linted,
  /// Lines select the package, but none lints every target with warnings denied.
  Partial,
  /// No line selects the package.
  Unlinted,
}

/// Whether a required step lints the package fully, partly, or not at all.
pub fn lint_verdict(facts: &LintFacts) -> Lint {
  if facts.full {
    Lint::Linted
  } else if facts.selected {
    Lint::Partial
  } else {
    Lint::Unlinted
  }
}

impl Lint {
  /// The code `xtask xtask-tests` prints and the Quint spec names.
  pub fn code(self) -> &'static str {
    match self {
      | Lint::Linted => "linted",
      | Lint::Partial => "partial",
      | Lint::Unlinted => "unlinted",
    }
  }
}
