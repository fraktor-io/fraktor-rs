// SPDX-License-Identifier: Apache-2.0
//! Fail-closed selection and gate soundness for the `check-tools` CI job (#2075).
//!
//! `check-tools` runs `tools/xtask` replays, `draft-ready`, `quint-shards-domain`, and
//! `syn-check` tests in parallel with `check-tests`. On pull requests and merge groups that
//! change only existing product crate code (`crates/<crate>/{src,tests,specs,benches,examples}/**`),
//! `check-tools` may be skipped. Any diff error, empty diff, non-product path, schedule, or
//! workflow dispatch forces `check-tools` to run.
#![no_std]

/// The GitHub Actions event kind that triggered `ci.yml`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
  PullRequest,
  MergeGroup,
  Schedule,
  WorkflowDispatch,
  Other,
}

/// Classification of a single repository-relative changed path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathKind {
  /// `crates/<crate>/(src|tests|specs|benches|examples)/...`
  ProductCrateCode,
  /// `crates/<crate>/Cargo.toml`
  CrateManifest,
  /// `crates/<crate>/build.rs`
  CrateBuildScript,
  /// `tools/**`
  Tools,
  /// `.github/**`
  Github,
  /// `scripts/**`
  Scripts,
  /// Root `Cargo.toml` or `Cargo.lock`
  RootCargo,
  /// `mbt-replays/**` or `mbt-replays.json`
  MbtReplays,
  /// `quint-verify/**` or `quint-verify.json`
  QuintVerify,
  /// `quint-fixtures/**`
  QuintFixtures,
  /// `Makefile.toml`
  Makefile,
  /// `docs/**` or any other unrecognized path
  Other,
}

/// Summary of the diff between base and head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiffState {
  /// Diff failed, base SHA was missing/zero, or target branch was not `main`.
  Unavailable,
  /// Diff succeeded with zero changed paths.
  Empty,
  /// Diff succeeded with at least one path and every path is `ProductCrateCode`.
  ProductCodeOnly,
  /// Diff succeeded with at least one path outside `ProductCrateCode`.
  HasNonProductPath,
}

/// Pure inputs to `should_run_check_tools`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckToolsInput {
  pub event: EventKind,
  pub docs_only: bool,
  pub diff: DiffState,
}

/// Outcome of a CI job observed by the `check` aggregator / gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobOutcome {
  Success,
  Failure,
  Cancelled,
  Skipped,
}

/// Gate verdict for the `check` aggregator / `Fraktor CI Gate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateVerdict {
  Pass,
  Fail,
}

/// Whether a single path kind forces `check-tools` to run.
pub fn path_requires_check_tools(kind: PathKind) -> bool {
  match kind {
    | PathKind::ProductCrateCode => false,
    | PathKind::CrateManifest
    | PathKind::CrateBuildScript
    | PathKind::Tools
    | PathKind::Github
    | PathKind::Scripts
    | PathKind::RootCargo
    | PathKind::MbtReplays
    | PathKind::QuintVerify
    | PathKind::QuintFixtures
    | PathKind::Makefile
    | PathKind::Other => true,
  }
}

/// Folds one classified path into the accumulated `DiffState`.
pub fn combine_path(state: DiffState, kind: PathKind) -> DiffState {
  match state {
    | DiffState::Unavailable => DiffState::Unavailable,
    | DiffState::HasNonProductPath => DiffState::HasNonProductPath,
    | DiffState::Empty | DiffState::ProductCodeOnly => {
      if path_requires_check_tools(kind) {
        DiffState::HasNonProductPath
      } else {
        DiffState::ProductCodeOnly
      }
    },
  }
}

/// Fail-closed decision on whether `check-tools` must run.
pub fn should_run_check_tools(input: CheckToolsInput) -> bool {
  match input.event {
    | EventKind::Schedule | EventKind::WorkflowDispatch | EventKind::Other => true,
    | EventKind::PullRequest | EventKind::MergeGroup => {
      if input.docs_only {
        return false;
      }
      match input.diff {
        | DiffState::ProductCodeOnly => false,
        | DiffState::Unavailable | DiffState::Empty | DiffState::HasNonProductPath => true,
      }
    },
  }
}

/// Gate soundness: when `tools_required` is true, `check-tools` must succeed (a skipped or failed
/// `check-tools` never passes). When `tools_required` is false, `check-tools` may be skipped or
/// succeed, but a failed or cancelled `check-tools` still fails the gate.
pub fn check_gate_verdict(
  tests: JobOutcome,
  lints: JobOutcome,
  tools_required: bool,
  tools: JobOutcome,
) -> GateVerdict {
  let tests_ok = matches!(tests, JobOutcome::Success);
  let lints_ok = matches!(lints, JobOutcome::Success);
  let tools_ok = if tools_required {
    matches!(tools, JobOutcome::Success)
  } else {
    matches!(tools, JobOutcome::Success | JobOutcome::Skipped)
  };
  if tests_ok && lints_ok && tools_ok {
    GateVerdict::Pass
  } else {
    GateVerdict::Fail
  }
}

/// Classifies a single repository-relative path into its `PathKind`.
pub fn classify_path(raw: &str) -> PathKind {
  if raw != raw.trim() {
    return PathKind::Other;
  }
  let mut path = raw;
  while let Some(rest) = path.strip_prefix("./") {
    path = rest;
  }
  if path.is_empty()
    || path.starts_with('/')
    || path.ends_with('/')
    || path.contains('\\')
    || path.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..")
  {
    return PathKind::Other;
  }
  match path {
    | "Cargo.toml" | "Cargo.lock" => return PathKind::RootCargo,
    | "Makefile.toml" => return PathKind::Makefile,
    | "mbt-replays.json" => return PathKind::MbtReplays,
    | "quint-verify.json" => return PathKind::QuintVerify,
    | _ => {},
  }
  if path.starts_with("tools/") {
    return PathKind::Tools;
  }
  if path.starts_with(".github/") {
    return PathKind::Github;
  }
  if path.starts_with("scripts/") {
    return PathKind::Scripts;
  }
  if path.starts_with("mbt-replays/") {
    return PathKind::MbtReplays;
  }
  if path.starts_with("quint-verify/") {
    return PathKind::QuintVerify;
  }
  if path.starts_with("quint-fixtures/") {
    return PathKind::QuintFixtures;
  }
  if let Some(after_crates) = path.strip_prefix("crates/") {
    if let Some((crate_name, rest)) = after_crates.split_once('/') {
      if crate_name.is_empty()
        || !crate_name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
      {
        return PathKind::Other;
      }
      if rest == "Cargo.toml" {
        return PathKind::CrateManifest;
      }
      if rest == "build.rs" {
        return PathKind::CrateBuildScript;
      }
      if let Some((subdir, file)) = rest.split_once('/') {
        if !file.is_empty() && matches!(subdir, "src" | "tests" | "specs" | "benches" | "examples") {
          return PathKind::ProductCrateCode;
        }
      }
    }
  }
  PathKind::Other
}

/// Summarizes an optional sequence of changed paths into a `DiffState`.
pub fn diff_state_from_paths<'a, I>(paths: Option<I>) -> DiffState
where
  I: IntoIterator<Item = &'a str>,
{
  let Some(iter) = paths else {
    return DiffState::Unavailable;
  };
  let mut state = DiffState::Empty;
  for path in iter {
    state = combine_path(state, classify_path(path));
  }
  state
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn classifies_product_code_paths() {
    for path in [
      "crates/fraktor-actor/src/lib.rs",
      "crates/fraktor-actor/tests/actor_spec.rs",
      "crates/fraktor-actor/specs/actor_lifecycle.qnt",
      "crates/fraktor-actor/benches/mailbox.rs",
      "crates/fraktor-actor/examples/hello.rs",
      "./crates/fraktor-stream-kernel/src/stage/mod.rs",
    ] {
      assert_eq!(classify_path(path), PathKind::ProductCrateCode, "{path}");
      assert!(!path_requires_check_tools(classify_path(path)), "{path}");
    }
  }

  #[test]
  fn classifies_non_product_paths_as_requiring_check_tools() {
    let cases = [
      ("crates/fraktor-actor/Cargo.toml", PathKind::CrateManifest),
      ("crates/fraktor-actor/build.rs", PathKind::CrateBuildScript),
      ("crates/fraktor-actor/README.md", PathKind::Other),
      ("Cargo.toml", PathKind::RootCargo),
      ("Cargo.lock", PathKind::RootCargo),
      ("Makefile.toml", PathKind::Makefile),
      ("tools/xtask/xtask/src/main.rs", PathKind::Tools),
      (".github/workflows/ci.yml", PathKind::Github),
      ("scripts/select_pr_ci_jobs.py", PathKind::Scripts),
      ("mbt-replays/foo.json", PathKind::MbtReplays),
      ("mbt-replays.json", PathKind::MbtReplays),
      ("quint-verify/foo.json", PathKind::QuintVerify),
      ("quint-verify.json", PathKind::QuintVerify),
      ("quint-fixtures/foo.json", PathKind::QuintFixtures),
      ("docs/guides/testing-and-verification.md", PathKind::Other),
      ("crates//src/file.rs", PathKind::Other),
      ("crates/./src/file.rs", PathKind::Other),
      ("crates/../src/file.rs", PathKind::Other),
      ("crates/bad name/src/file.rs", PathKind::Other),
      (" crates/fraktor-actor/src/outside.rs", PathKind::Other),
      ("crates/fraktor-actor/src/outside.rs ", PathKind::Other),
      ("../escape.rs", PathKind::Other),
      ("/abs/crates/fraktor-actor/src/lib.rs", PathKind::Other),
      ("", PathKind::Other),
    ];
    for (path, expected) in cases {
      assert_eq!(classify_path(path), expected, "{path}");
      assert!(path_requires_check_tools(expected), "{path}");
    }
  }

  #[test]
  fn fail_closed_and_schedule_semantics() {
    assert!(!should_run_check_tools(CheckToolsInput {
      event: EventKind::PullRequest,
      docs_only: true,
      diff: DiffState::Unavailable,
    }));
    assert!(!should_run_check_tools(CheckToolsInput {
      event: EventKind::PullRequest,
      docs_only: false,
      diff: DiffState::ProductCodeOnly,
    }));
    assert!(!should_run_check_tools(CheckToolsInput {
      event: EventKind::MergeGroup,
      docs_only: false,
      diff: DiffState::ProductCodeOnly,
    }));
    for diff in [DiffState::Unavailable, DiffState::Empty, DiffState::HasNonProductPath] {
      assert!(should_run_check_tools(CheckToolsInput { event: EventKind::PullRequest, docs_only: false, diff }));
      assert!(should_run_check_tools(CheckToolsInput { event: EventKind::MergeGroup, docs_only: false, diff }));
    }
    for event in [EventKind::Schedule, EventKind::WorkflowDispatch, EventKind::Other] {
      for docs_only in [false, true] {
        assert!(should_run_check_tools(CheckToolsInput { event, docs_only, diff: DiffState::ProductCodeOnly }));
      }
    }
  }

  #[test]
  fn gate_soundness() {
    assert_eq!(
      check_gate_verdict(JobOutcome::Success, JobOutcome::Success, true, JobOutcome::Success),
      GateVerdict::Pass
    );
    assert_eq!(
      check_gate_verdict(JobOutcome::Success, JobOutcome::Success, true, JobOutcome::Skipped),
      GateVerdict::Fail
    );
    assert_eq!(
      check_gate_verdict(JobOutcome::Success, JobOutcome::Success, true, JobOutcome::Failure),
      GateVerdict::Fail
    );
    assert_eq!(
      check_gate_verdict(JobOutcome::Success, JobOutcome::Success, false, JobOutcome::Skipped),
      GateVerdict::Pass
    );
    assert_eq!(
      check_gate_verdict(JobOutcome::Success, JobOutcome::Success, false, JobOutcome::Success),
      GateVerdict::Pass
    );
    assert_eq!(
      check_gate_verdict(JobOutcome::Success, JobOutcome::Success, false, JobOutcome::Failure),
      GateVerdict::Fail
    );
  }
}
