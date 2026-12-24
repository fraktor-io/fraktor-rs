// SPDX-License-Identifier: Apache-2.0
//! Replays the named runs of `tools/xtask/specs/spec_separation.qnt` on the real
//! `xtask spec-kind` (#2745).
//!
//! The driver keeps a git repository whose last commit is the model's `main`. Each step edits its
//! files or commits them, runs the command, and compares the errors, the warnings and the exit
//! code with the model. A negative control hides what one rule reports, as a command without that
//! rule would, and names the step at which the replay stops and the finding that is missing there.
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spec_kind_domain::{RowVerdict, Verdict};
use tempfile::{tempdir, TempDir};

#[path = "spec_kind/repository.rs"]
mod repository;
use repository::{create, git, run_cli, write, LIST};

const A: &str = "crates/lib-a/specs/a.qnt";
const B: &str = "crates/lib-a/specs/b.qnt";

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// A spec with a certain finding needs no row.
  AcceptsUnlistedSpec,
  /// A spec of `main` may get a row.
  AcceptsAddedRow,
  /// A row may stay when its finding is gone.
  AcceptsUnusedRow,
  /// A row may go while its finding is still there.
  AcceptsRemovedRow,
  /// A row needs no reason.
  AcceptsRowWithoutReason,
  /// A line in no known form is skipped.
  SkipsBrokenRow,
  /// The file may vanish together with its rows.
  AcceptsMissingList,
  /// A row excuses a difference from Pekko.
  ExcusesDifference,
  /// Accepted rows print nothing.
  PrintsNoWarning,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Finding {
  code: String,
  path: String,
}

fn finding(code: &str, path: &str) -> Finding {
  Finding { code: code.into(), path: path.into() }
}

/// What one run of the command shows.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
  report: BTreeSet<Finding>,
  warned: BTreeSet<Finding>,
  passes: bool,
}

impl View {
  /// Reads `[CODE] <path>: …`, `[CODE] <list>:<line>: …` and
  /// `warning[unseparated-spec]: <path>: CODE, CODE`.
  fn of(root: &Path) -> Self {
    let output = run_cli(root);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(matches!(output.status.code(), Some(0 | 1)), "{stderr}");
    let mut view = Self { passes: output.status.success(), ..Self::default() };
    for line in stderr.lines() {
      if let Some((path, codes)) =
        line.strip_prefix("warning[unseparated-spec]: ").and_then(|rest| rest.split_once(": "))
      {
        view.warned.extend(codes.split(", ").map(|code| finding(code, path)));
      } else if let Some((code, rest)) = line.strip_prefix('[').and_then(|rest| rest.split_once("] ")) {
        let place = rest.split_once(": ").unwrap().0;
        view.report.insert(finding(code, if place.starts_with(LIST) { LIST } else { place }));
      }
    }
    view
  }

  /// The view of a command without one rule, and what that command keeps to itself.
  fn without(mut self, rule: Fault, rows: &BTreeMap<String, String>) -> (Self, BTreeSet<Finding>) {
    let hides = |finding: &Finding| match rule {
      | Fault::AcceptsUnlistedSpec => finding.code == "HIDDEN_ITEM",
      | Fault::AcceptsAddedRow => finding.code == "ROW_ADDED",
      | Fault::AcceptsUnusedRow => finding.code == "ROW_UNUSED",
      | Fault::AcceptsRemovedRow => finding.code == "ROW_REMOVED",
      | Fault::AcceptsRowWithoutReason => finding.code == "REASON_MISSING",
      | Fault::SkipsBrokenRow => finding.code == "SPEC_KIND_INPUT" && finding.path == LIST,
      | Fault::AcceptsMissingList => finding.code == "LIST_GONE",
      | Fault::ExcusesDifference => finding.code == "CAUTION_NOT_APPROVED" && rows.contains_key(&finding.path),
      | Fault::PrintsNoWarning => false,
    };
    if rule == Fault::PrintsNoWarning {
      let hidden = std::mem::take(&mut self.warned);
      return (self, hidden);
    }
    let (hidden, report): (BTreeSet<_>, BTreeSet<_>) = self.report.into_iter().partition(hides);
    (Self { passes: report.is_empty(), report, warned: self.warned }, hidden)
  }
}

/// Writes the spec at `path` in one of the model's shapes, with its positive replay.
fn write_spec(root: &Path, path: &str, shape: &str) {
  let name = Path::new(path).file_stem().unwrap().to_str().unwrap();
  let outside = format!("crates/lib-a/tests/{name}_test.rs");
  let inside = format!("crates/lib-a/src/{name}_test.rs");
  let registration = format!("mbt-replays/{name}.json");
  for stale in [path, &outside, &inside, &registration] {
    match fs::remove_file(root.join(stale)) {
      | Err(err) if err.kind() == ErrorKind::NotFound => {},
      | removed => removed.unwrap(),
    }
  }
  if shape == "absent" {
    return;
  }
  let header = match shape {
    | "open-boundary" => "// spec-kind: boundary\n",
    | "loose-model" => "// spec-kind: impl\n",
    | "unreadable" => "// spec-kind: contract\n",
    | "undeclared" => "",
    | _ => "// spec-kind: interface\n",
  };
  let source = if shape == "uncited" { "" } else { "// Pekko v2.0.0, Mailbox.scala:219.\n" };
  let caution = if shape.ends_with("caution") { "// CAUTION fraktor drops the message.\n" } else { "" };
  let module = format!("module {name} {{\n  var open: bool\n  action init = open' = true\n}}\n");
  write(root, path, &format!("{header}{source}{caution}{module}"));

  let seen = if shape.ends_with("unseen") { "true" } else { "open" };
  let hidden = if shape.starts_with("hidden") { "use lib_a::test_support;\n" } else { "" };
  let crate_name = if shape == "through-tool" { "demo_tool" } else { "lib_a" };
  let replay = if shape == "in-crate" { &inside } else { &outside };
  write(root, replay, &format!("use {crate_name}::Door;\n{hidden}assert!({seen});\n"));
  let entry = serde_json::json!({"spec": path, "source": replay, "target_crate": "lib-a", "role": "positive"});
  write(root, &registration, &entry.to_string());
}

fn write_list(root: &Path, rows: &BTreeMap<String, String>) {
  let line = |(path, row): (&String, &String)| match row.as_str() {
    | "none" => String::new(),
    | "bare" => format!("{path}\n"),
    | "reasoned" => format!("{path}  # moved from crates/lib-a/specs/old.qnt\n"),
    | "broken" => format!("{path} # one space\n"),
    | other => panic!("unknown row {other}"),
  };
  write(root, LIST, &rows.iter().map(line).collect::<String>());
}

fn commit(root: &Path) {
  git(root, &["add", "-A"]);
  git(root, &["commit", "-q", "--allow-empty", "-m", "main"]);
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
  event:  String,
  view:   View,
  /// What the fault kept back at this step.
  hidden: BTreeSet<Finding>,
}

type Log = Rc<RefCell<Vec<Observation>>>;

struct Replay {
  fault:     Option<Fault>,
  directory: TempDir,
  rows:      BTreeMap<String, String>,
  log:       Log,
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { nondet: &["event"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let picked = |name: &str| {
      let value = step.nondet_picks.get(name).unwrap_or_else(|| panic!("the event has {name}"));
      String::deserialize(value.clone())
    };
    let root = self.directory.path();
    match step.action_taken.as_str() {
      | "Started" => {
        create(root, &[("lib-a", "crates/lib-a"), ("demo-examples", "examples")]);
        write_spec(root, A, "hidden");
        commit(root);
      },
      | "Wrote" => write_spec(root, &picked("path")?, &picked("shape")?),
      | "Listed" => {
        self.rows.insert(picked("path")?, picked("row")?);
        write_list(root, &self.rows);
      },
      | "RemovedList" => {
        self.rows.clear();
        fs::remove_file(root.join(LIST))?;
      },
      | "Merged" => commit(root),
      | other => panic!("unknown event {other}"),
    }
    let view = View::of(root);
    let (view, hidden) = match self.fault {
      | Some(rule) => view.without(rule, &self.rows),
      | None => (view, BTreeSet::new()),
    };
    self.log.borrow_mut().push(Observation { event: step.action_taken.clone(), view, hidden });
    Ok(())
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.log.borrow().last().expect("a step before the state").view.clone())
  }
}

fn replay(run: &str, fault: Option<Fault>) -> (Result<()>, Vec<Observation>) {
  let log = Log::default();
  let driver = Replay { fault, directory: tempdir().unwrap(), rows: BTreeMap::new(), log: Rc::clone(&log) };
  let spec: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("specs/spec_separation.qnt");
  let result = run_test(driver, Config {
    test_name:  run.into(),
    gen_config: TestConfig {
      spec:        spec.to_string_lossy().into_owned(),
      main:        Some("spec_separation".into()),
      test:        run.into(),
      max_samples: Some(1),
      seed:        "0x2745".into(),
    },
  });
  let log = log.borrow().clone();
  (result, log)
}

fn verdict_code(verdict: Verdict) -> Option<&'static str> {
  match verdict {
    | Verdict::Allowed => None,
    | Verdict::InterfaceReplayInCrate => Some("INTERFACE_REPLAY_IN_CRATE"),
    | Verdict::InterfaceReplayOffSurface => Some("INTERFACE_REPLAY_OFF_SURFACE"),
    | Verdict::HiddenItem => Some("HIDDEN_ITEM"),
    | Verdict::NoContractForm => Some("NO_CONTRACT_FORM"),
    | Verdict::NoContractAbove => Some("NO_CONTRACT_ABOVE"),
    | Verdict::StateNotSeen => Some("STATE_NOT_SEEN"),
    | Verdict::NoPekkoLines => Some("NO_PEKKO_LINES"),
    | Verdict::CautionNotApproved => Some("CAUTION_NOT_APPROVED"),
    | Verdict::KindUndeclared => Some("KIND_UNDECLARED"),
    | Verdict::KindUnreadable => Some("SPEC_KIND_INPUT"),
  }
}

fn row_verdict_code(verdict: RowVerdict) -> Option<&'static str> {
  match verdict {
    | RowVerdict::Clear | RowVerdict::Listed | RowVerdict::Stopped => None,
    | RowVerdict::RowUnused => Some("ROW_UNUSED"),
    | RowVerdict::RowAdded => Some("ROW_ADDED"),
    | RowVerdict::RowRemoved => Some("ROW_REMOVED"),
    | RowVerdict::ReasonMissing => Some("REASON_MISSING"),
    | RowVerdict::RowBroken => Some("SPEC_KIND_INPUT"),
  }
}

#[test]
fn replays_every_named_run() {
  let runs = [
    ("firstListTest", 11),
    ("shrinkingListTest", 13),
    ("hintsTest", 10),
    ("errorsTest", 10),
    ("brokenRowTest", 6),
    ("listGoneTest", 9),
    ("shapesTest", 10),
  ];
  let (mut events, mut codes) = (BTreeSet::new(), BTreeSet::new());
  for (run, steps) in runs {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|error| panic!("{run}: {error:#}"));
    assert_eq!(log.len(), steps, "{run} must replay from its first state to its last");
    for seen in log {
      events.insert(seen.event);
      codes.extend(seen.view.report.into_iter().chain(seen.view.warned).map(|finding| finding.code));
    }
  }
  assert_eq!(events, BTreeSet::from(["Listed", "Merged", "RemovedList", "Started", "Wrote"].map(String::from)));
  let verdicts = [
    Verdict::Allowed,
    Verdict::InterfaceReplayInCrate,
    Verdict::InterfaceReplayOffSurface,
    Verdict::HiddenItem,
    Verdict::NoContractForm,
    Verdict::NoContractAbove,
    Verdict::StateNotSeen,
    Verdict::NoPekkoLines,
    Verdict::CautionNotApproved,
    Verdict::KindUndeclared,
    Verdict::KindUnreadable,
  ];
  let row_verdicts = [
    RowVerdict::Clear,
    RowVerdict::Listed,
    RowVerdict::Stopped,
    RowVerdict::RowUnused,
    RowVerdict::RowAdded,
    RowVerdict::RowRemoved,
    RowVerdict::ReasonMissing,
    RowVerdict::RowBroken,
  ];
  let every_code: BTreeSet<String> = verdicts
    .into_iter()
    .filter_map(verdict_code)
    .chain(row_verdicts.into_iter().filter_map(row_verdict_code))
    .chain(["LIST_GONE"])
    .map(String::from)
    .collect();
  assert_eq!(codes, every_code, "a code of the command is never replayed");
}

/// Where the replay of a command without one rule stops, and what that command leaves out there.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:    usize,
  event:   String,
  missing: BTreeSet<Finding>,
}

fn divergence(run: &str, fault: Fault) -> Divergence {
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command without the rule must not match the model");
  assert_eq!(error.to_string(), "State invariant failed", "{run} must stop on a state difference: {error:#}");
  let last = log.last().unwrap();
  Divergence { step: log.len() - 1, event: last.event.clone(), missing: last.hidden.clone() }
}

fn diverges(step: usize, event: &str, code: &str, path: &str) -> Divergence {
  Divergence { step, event: event.into(), missing: [finding(code, path)].into() }
}

#[test]
fn rejects_a_command_that_accepts_an_unlisted_spec() {
  assert_eq!(divergence("firstListTest", Fault::AcceptsUnlistedSpec), diverges(0, "Started", "HIDDEN_ITEM", A));
}

#[test]
fn rejects_a_command_that_accepts_a_row_for_a_spec_of_main() {
  assert_eq!(divergence("shrinkingListTest", Fault::AcceptsAddedRow), diverges(7, "Listed", "ROW_ADDED", A));
}

#[test]
fn rejects_a_command_that_accepts_a_row_without_a_finding() {
  assert_eq!(divergence("shrinkingListTest", Fault::AcceptsUnusedRow), diverges(3, "Wrote", "ROW_UNUSED", A));
}

#[test]
fn rejects_a_command_that_accepts_a_removed_row() {
  assert_eq!(divergence("hintsTest", Fault::AcceptsRemovedRow), diverges(4, "Listed", "ROW_REMOVED", A));
}

#[test]
fn rejects_a_command_that_accepts_a_row_without_a_reason() {
  assert_eq!(divergence("firstListTest", Fault::AcceptsRowWithoutReason), diverges(4, "Listed", "REASON_MISSING", B));
}

#[test]
fn rejects_a_command_that_skips_a_line_it_cannot_read() {
  assert_eq!(divergence("brokenRowTest", Fault::SkipsBrokenRow), diverges(1, "Listed", "SPEC_KIND_INPUT", LIST));
}

#[test]
fn rejects_a_command_that_accepts_a_missing_list() {
  assert_eq!(divergence("listGoneTest", Fault::AcceptsMissingList), diverges(3, "RemovedList", "LIST_GONE", LIST));
}

#[test]
fn rejects_a_command_whose_rows_excuse_a_difference_from_pekko() {
  assert_eq!(divergence("errorsTest", Fault::ExcusesDifference), diverges(4, "Listed", "CAUTION_NOT_APPROVED", B));
}

#[test]
fn rejects_a_command_that_prints_no_warning() {
  assert_eq!(divergence("firstListTest", Fault::PrintsNoWarning), diverges(1, "Listed", "HIDDEN_ITEM", A));
}
