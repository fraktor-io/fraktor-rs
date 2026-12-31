// SPDX-License-Identifier: Apache-2.0
//! Fail-closed selection and gate soundness for the `check-tools` CI job (#2075).
//!
//! `check-tools` runs `tools/xtask` replays, `draft-ready`, `quint-shards-domain`, and
//! `syn-check` tests in parallel with `check-tests`. On pull requests and merge groups that
//! change only existing product crate code (`crates/<crate>/{src,tests,specs,benches,examples}/**`)
//! and product records whose content none of these tests read, `check-tools` may be skipped. Any
//! diff error, empty diff, non-product path, schedule, or workflow dispatch forces `check-tools` to
//! run.
#![no_std]

pub mod receipts;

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
  /// One of the records in `is_product_record`, whose content no step of `check-tools` reads
  ProductRecord,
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
  /// Diff succeeded with at least one path and every path is `ProductCrateCode` or `ProductRecord`.
  ProductCodeOnly,
  /// Diff succeeded with at least one path of any other kind.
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
    | PathKind::ProductCrateCode | PathKind::ProductRecord => false,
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

/// The outcome of `check-tools` for the gate, from that of its matrix and of the job that compares
/// the shards with the plan. Shards that all ended well count only when that job agrees, so a
/// matrix that lost a shard is a failure and never a skipped job.
pub fn joined_outcome(matrix: JobOutcome, gate: JobOutcome) -> JobOutcome {
  match (matrix, gate) {
    | (JobOutcome::Success, JobOutcome::Success) => JobOutcome::Success,
    | (JobOutcome::Success, _) => JobOutcome::Failure,
    | (other, _) => other,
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

/// Records that a product change updates next to its code and whose content no step of
/// `check-tools` reads. The fast gates check the content and fail when a file is missing.
/// `ledger/nodes.yaml` and `docs/pekko-differences/` are not in the list: `goal_complete_gate`
/// tests depend on them.
fn is_product_record(path: &str) -> bool {
  matches!(path, "docs/verification/public-api-coverage.tsv" | "docs/verification/public-api-evidence.json")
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
  if is_product_record(path) {
    return PathKind::ProductRecord;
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

/// Classification of a single normalized changed path for the `quint-pr-checks` CI job (#2879).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuintPrPathKind {
  /// Empty, absolute, or containing a `..` segment.
  InvalidPath,
  /// `*.qnt`
  QuintSpec,
  /// `quint-fixtures/**`
  QuintFixture,
  /// `quint-verify/**` or `quint-verify.json`
  QuintVerify,
  /// `mbt-replays/**` or `mbt-replays.json`
  MbtReplay,
  /// Scripts, checker sources, Node packages, and CI files that `quint-pr-checks` runs.
  QuintTooling,
  /// `*_traces.json`
  TraceJson,
  /// `{crates,tools,examples}/**/*.json`
  ScopedJson,
  /// Any other path.
  Other,
}

/// Summary of the diff between base and head for `quint-pr-checks`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuintPrDiffState {
  /// Diff failed, base SHA was missing/zero, or target branch was not `main`.
  Unavailable,
  /// Diff succeeded with zero changed paths.
  Empty,
  /// Diff succeeded with at least one path and none is an input of `quint-pr-checks`.
  NoQuintCheckPath,
  /// Diff succeeded with at least one path that is an input of `quint-pr-checks`.
  HasQuintCheckPath,
}

/// Pure inputs to `should_run_quint_pr_checks`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuintPrChecksInput {
  pub event: EventKind,
  pub docs_only: bool,
  pub diff: QuintPrDiffState,
}

/// Whether a single path kind forces `quint-pr-checks` to run.
pub fn path_requires_quint_pr_checks(kind: QuintPrPathKind) -> bool {
  match kind {
    | QuintPrPathKind::Other => false,
    | QuintPrPathKind::InvalidPath
    | QuintPrPathKind::QuintSpec
    | QuintPrPathKind::QuintFixture
    | QuintPrPathKind::QuintVerify
    | QuintPrPathKind::MbtReplay
    | QuintPrPathKind::QuintTooling
    | QuintPrPathKind::TraceJson
    | QuintPrPathKind::ScopedJson => true,
  }
}

/// Folds one classified path into the accumulated `QuintPrDiffState`.
pub fn combine_quint_pr_path(state: QuintPrDiffState, kind: QuintPrPathKind) -> QuintPrDiffState {
  match state {
    | QuintPrDiffState::Unavailable => QuintPrDiffState::Unavailable,
    | QuintPrDiffState::HasQuintCheckPath => QuintPrDiffState::HasQuintCheckPath,
    | QuintPrDiffState::Empty | QuintPrDiffState::NoQuintCheckPath => {
      if path_requires_quint_pr_checks(kind) {
        QuintPrDiffState::HasQuintCheckPath
      } else {
        QuintPrDiffState::NoQuintCheckPath
      }
    },
  }
}

/// Fail-closed decision on whether `quint-pr-checks` must run. Only pull requests run it.
pub fn should_run_quint_pr_checks(input: QuintPrChecksInput) -> bool {
  match input.event {
    | EventKind::MergeGroup | EventKind::Schedule | EventKind::WorkflowDispatch | EventKind::Other => false,
    | EventKind::PullRequest => {
      if input.docs_only {
        return false;
      }
      match input.diff {
        | QuintPrDiffState::NoQuintCheckPath => false,
        | QuintPrDiffState::Unavailable | QuintPrDiffState::Empty | QuintPrDiffState::HasQuintCheckPath => true,
      }
    },
  }
}

/// Classifies a normalized path (trimmed, `/` separators, no leading `./`) as
/// `_is_quint_pr_check_path` in `scripts/select_pr_ci_jobs.py` does.
pub fn classify_quint_pr_path(path: &str) -> QuintPrPathKind {
  if path.is_empty() || path.starts_with('/') || path.split('/').any(|seg| seg == "..") {
    return QuintPrPathKind::InvalidPath;
  }
  if path.ends_with(".qnt") {
    return QuintPrPathKind::QuintSpec;
  }
  if path.starts_with("quint-fixtures/") {
    return QuintPrPathKind::QuintFixture;
  }
  if path == "quint-verify.json" || path.starts_with("quint-verify/") {
    return QuintPrPathKind::QuintVerify;
  }
  if path == "mbt-replays.json" || path.starts_with("mbt-replays/") {
    return QuintPrPathKind::MbtReplay;
  }
  if is_quint_tooling_path(path) {
    return QuintPrPathKind::QuintTooling;
  }
  if path.ends_with("_traces.json") {
    return QuintPrPathKind::TraceJson;
  }
  if path.ends_with(".json") && ["crates/", "tools/", "examples/"].iter().any(|dir| path.starts_with(dir)) {
    return QuintPrPathKind::ScopedJson;
  }
  QuintPrPathKind::Other
}

fn is_quint_tooling_path(path: &str) -> bool {
  matches!(
    path,
    "tools/xtask/Cargo.lock"
      | "tools/xtask/src/bin/quint-pr-specs.rs"
      | "tools/xtask/src/quint_content.rs"
      | "tools/xtask/xtask/src/main.rs"
      | "scripts/quint-check-specs.sh"
      | "scripts/select_pr_ci_jobs.py"
      | "package.json"
      | "package-lock.json"
      | ".github/workflows/ci.yml"
  ) || [
    "tools/xtask/quint-pr-specs-domain/",
    "tools/xtask/xtask/src/quint_fixtures",
    "tools/xtask/quint-fixtures-domain/",
    "patches/",
    ".github/actions/quint-evaluator/",
  ]
  .iter()
  .any(|prefix| path.starts_with(prefix))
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

  const QUINT_PR_KINDS: [QuintPrPathKind; 9] = [
    QuintPrPathKind::InvalidPath,
    QuintPrPathKind::QuintSpec,
    QuintPrPathKind::QuintFixture,
    QuintPrPathKind::QuintVerify,
    QuintPrPathKind::MbtReplay,
    QuintPrPathKind::QuintTooling,
    QuintPrPathKind::TraceJson,
    QuintPrPathKind::ScopedJson,
    QuintPrPathKind::Other,
  ];
  const QUINT_PR_DIFFS: [QuintPrDiffState; 4] = [
    QuintPrDiffState::Unavailable,
    QuintPrDiffState::Empty,
    QuintPrDiffState::NoQuintCheckPath,
    QuintPrDiffState::HasQuintCheckPath,
  ];

  #[test]
  fn classifies_quint_pr_paths() {
    let cases = [
      ("", QuintPrPathKind::InvalidPath),
      ("/crates/actor/src/lib.rs", QuintPrPathKind::InvalidPath),
      ("..", QuintPrPathKind::InvalidPath),
      ("../lib.rs", QuintPrPathKind::InvalidPath),
      ("crates/../lib.rs", QuintPrPathKind::InvalidPath),
      ("crates/..", QuintPrPathKind::InvalidPath),
      ("crates/actor/kernel/specs/impl/a_impl.qnt", QuintPrPathKind::QuintSpec),
      (".qnt", QuintPrPathKind::QuintSpec),
      ("quint-fixtures/a.json", QuintPrPathKind::QuintFixture),
      ("quint-verify/a.json", QuintPrPathKind::QuintVerify),
      ("quint-verify.json", QuintPrPathKind::QuintVerify),
      ("mbt-replays/a.json", QuintPrPathKind::MbtReplay),
      ("mbt-replays.json", QuintPrPathKind::MbtReplay),
      ("tools/xtask/Cargo.lock", QuintPrPathKind::QuintTooling),
      ("tools/xtask/src/bin/quint-pr-specs.rs", QuintPrPathKind::QuintTooling),
      ("tools/xtask/quint-pr-specs-domain/src/lib.rs", QuintPrPathKind::QuintTooling),
      ("tools/xtask/src/quint_content.rs", QuintPrPathKind::QuintTooling),
      ("tools/xtask/xtask/src/main.rs", QuintPrPathKind::QuintTooling),
      ("tools/xtask/xtask/src/quint_fixtures.rs", QuintPrPathKind::QuintTooling),
      ("tools/xtask/xtask/src/quint_fixtures/run.rs", QuintPrPathKind::QuintTooling),
      ("tools/xtask/quint-fixtures-domain/src/lib.rs", QuintPrPathKind::QuintTooling),
      ("scripts/quint-check-specs.sh", QuintPrPathKind::QuintTooling),
      ("scripts/select_pr_ci_jobs.py", QuintPrPathKind::QuintTooling),
      ("package.json", QuintPrPathKind::QuintTooling),
      ("package-lock.json", QuintPrPathKind::QuintTooling),
      ("patches/quint.patch", QuintPrPathKind::QuintTooling),
      (".github/actions/quint-evaluator/action.yml", QuintPrPathKind::QuintTooling),
      (".github/workflows/ci.yml", QuintPrPathKind::QuintTooling),
      ("docs/a_traces.json", QuintPrPathKind::TraceJson),
      ("crates/actor/kernel/tests/a_traces.json", QuintPrPathKind::TraceJson),
      ("crates/actor/kernel/tests/a.json", QuintPrPathKind::ScopedJson),
      ("tools/a.json", QuintPrPathKind::ScopedJson),
      ("examples/a/b.json", QuintPrPathKind::ScopedJson),
      ("crates/actor/kernel/src/lib.rs", QuintPrPathKind::Other),
      ("crates/actor/..hidden/lib.rs", QuintPrPathKind::Other),
      ("docs/a.json", QuintPrPathKind::Other),
      ("docs/quint-verify.json", QuintPrPathKind::Other),
      ("quint-fixtures", QuintPrPathKind::Other),
      ("website/package.json", QuintPrPathKind::Other),
      (".github/workflows/lean-verify.yml", QuintPrPathKind::Other),
      ("a.qnt.md", QuintPrPathKind::Other),
    ];
    for (path, expected) in cases {
      assert_eq!(classify_quint_pr_path(path), expected, "{path}");
    }
    for kind in QUINT_PR_KINDS {
      assert!(cases.iter().any(|(_, expected)| *expected == kind), "no path for {kind:?}");
      assert_eq!(path_requires_quint_pr_checks(kind), kind != QuintPrPathKind::Other, "{kind:?}");
    }
  }

  #[test]
  fn combining_quint_pr_paths_never_loses_a_required_run() {
    let runs =
      |diff| should_run_quint_pr_checks(QuintPrChecksInput { event: EventKind::PullRequest, docs_only: false, diff });
    for kind in QUINT_PR_KINDS {
      let fresh = if kind == QuintPrPathKind::Other {
        QuintPrDiffState::NoQuintCheckPath
      } else {
        QuintPrDiffState::HasQuintCheckPath
      };
      for (state, expected) in [
        (QuintPrDiffState::Unavailable, QuintPrDiffState::Unavailable),
        (QuintPrDiffState::HasQuintCheckPath, QuintPrDiffState::HasQuintCheckPath),
        (QuintPrDiffState::Empty, fresh),
        (QuintPrDiffState::NoQuintCheckPath, fresh),
      ] {
        let combined = combine_quint_pr_path(state, kind);
        assert_eq!(combined, expected, "{state:?} + {kind:?}");
        // An empty diff runs fail-closed, so only a non-empty diff is monotone.
        assert!(state == QuintPrDiffState::Empty || !runs(state) || runs(combined), "{state:?} + {kind:?}");
      }
    }
  }

  #[test]
  fn quint_pr_checks_run_only_on_pull_requests_and_fail_closed() {
    for event in [
      EventKind::PullRequest,
      EventKind::MergeGroup,
      EventKind::Schedule,
      EventKind::WorkflowDispatch,
      EventKind::Other,
    ] {
      for docs_only in [false, true] {
        for diff in QUINT_PR_DIFFS {
          let expected =
            event == EventKind::PullRequest && !docs_only && diff != QuintPrDiffState::NoQuintCheckPath;
          assert_eq!(
            should_run_quint_pr_checks(QuintPrChecksInput { event, docs_only, diff }),
            expected,
            "{event:?} docs_only={docs_only} {diff:?}"
          );
        }
      }
    }
  }
}
