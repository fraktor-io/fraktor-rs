// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/quint_spec_bounds.qnt` through the real `quint-spec-bounds` binary on small
//! repositories, with negative controls (Refs #2222).

use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use quint_spec_bounds_domain::{is_unchecked_split, passes, verdict, Base, Verdict};
use serde::Deserialize;
use workflow_verify::quint_spec_bounds::{observe, LIST};

const BIN: &str = env!("CARGO_BIN_EXE_quint-spec-bounds");
const CHECKER: &str = "tools/xtask/quint-spec-bounds-domain/Cargo.toml";

/// `(lines, cap, base lines, base cap)`, with -1 lines for a missing spec and cap 0 for no row.
type Sizes = (i64, i64, i64, i64);

/// `cases` of the spec, in its order: whether there is a base, whether the base has the check, and
/// the specs.
const CASES: &[(bool, bool, &[Sizes])] = &[
  (true, true, &[(600, 0, -1, 0)]),
  (true, true, &[(601, 0, -1, 0)]),
  (true, true, &[(650, 650, 640, 650)]),
  (true, true, &[(651, 650, 650, 650)]),
  (true, true, &[(640, 0, 640, 0)]),
  (true, true, &[(620, 0, 640, 0)]),
  (true, true, &[(641, 0, 640, 0)]),
  (false, true, &[(640, 0, 640, 0)]),
  (true, true, &[(700, 0, 700, 700)]),
  (true, true, &[(640, 650, 640, 0)]),
  (true, true, &[(640, 650, -1, 0)]),
  (true, true, &[(655, 700, 655, 650)]),
  (true, true, &[(650, 700, 690, 700)]),
  (true, true, &[(650, 650, 690, 700)]),
  (true, true, &[(600, 650, 640, 650)]),
  (true, true, &[(600, 0, 640, 650)]),
  (true, true, &[(640, 640, 640, 650)]),
  (true, false, &[(640, 650, 640, 0)]),
  (true, true, &[(600, 0, 700, 700), (100, 0, -1, 0)]),
  (true, true, &[(-1, 0, 700, 700), (100, 0, -1, 0)]),
  (true, true, &[(700, 700, 700, 700), (100, 0, -1, 0)]),
  (true, true, &[(655, 650, 660, 650)]),
  (false, true, &[(650, 650, 640, 650)]),
  (false, true, &[(651, 650, 640, 650)]),
];

/// A check with one defect: it misreads a fact, or ignores the split rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// Accepts a listed spec that grows within its cap.
  AcceptListedGrowth,
  /// Excuses a spec without a row that exceeded the ceiling in the base even when it grows.
  IgnoreGrowth,
  /// Excuses an overflow without a base.
  ExcuseWithoutBase,
  /// Compares only the lines with the base, not the limits.
  IgnoreDeletedRow,
  /// Accepts a row the base does not have.
  AcceptNewRow,
  /// Accepts a higher cap.
  AcceptRaisedRow,
  /// Leaves a cap that is too high.
  AcceptLooseRow,
  /// Accepts a split.
  IgnoreSplit,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  index:         usize,
  last_verdicts: BTreeMap<i64, String>,
  last_exit:     i64,
}

fn git(dir: &Path, args: &[&str]) {
  let status = Command::new("git")
    .current_dir(dir)
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .args(["-c", "user.name=replay", "-c", "user.email=replay@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .status()
    .unwrap();
  assert!(status.success(), "git {args:?}");
}

fn write(dir: &Path, path: &str, text: &str) {
  let file = dir.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn path_of(id: usize) -> String {
  format!("crates/c/specs/s{id}.qnt")
}

/// Commits the specs with these lines and rows.
fn commit(dir: &Path, sizes: &[(i64, i64)], message: &str) {
  let _ = fs::remove_dir_all(dir.join("crates"));
  let mut rows = String::new();
  for (id, (lines, cap)) in sizes.iter().enumerate() {
    if let Ok(lines) = usize::try_from(*lines) {
      write(dir, &path_of(id), &"// line\n".repeat(lines));
    }
    if *cap != 0 {
      rows.push_str(&format!("s{id} {cap}\n"));
    }
  }
  write(dir, "keep", "");
  if rows.is_empty() {
    let _ = fs::remove_file(dir.join(LIST));
  } else {
    write(dir, LIST, &rows);
  }
  git(dir, &["add", "-A"]);
  git(dir, &["commit", "-q", "--allow-empty", "-m", message]);
}

fn repo(base_checks: bool, specs: &[Sizes]) -> tempfile::TempDir {
  let dir = tempfile::tempdir().unwrap();
  git(dir.path(), &["init", "-q", "-b", "main"]);
  if base_checks {
    write(dir.path(), CHECKER, "");
  }
  commit(dir.path(), &specs.iter().map(|spec| (spec.2, spec.3)).collect::<Vec<_>>(), "base");
  commit(dir.path(), &specs.iter().map(|spec| (spec.0, spec.1)).collect::<Vec<_>>(), "change");
  dir
}

fn command(dir: &Path, event: &str) -> Command {
  let mut command = Command::new(BIN);
  command.current_dir(dir).env("GITHUB_EVENT_NAME", event);
  for name in ["GITHUB_ACTIONS", "GITHUB_STEP_SUMMARY", "MBT_BASE_SHA"] {
    command.env_remove(name);
  }
  command
}

fn stderr(output: &Output) -> String {
  String::from_utf8(output.stderr.clone()).unwrap()
}

fn event(has_base: bool) -> &'static str {
  if has_base {
    "pull_request"
  } else {
    "schedule"
  }
}

fn real_view(dir: &Path, has_base: bool, specs: &[Sizes]) -> (BTreeMap<i64, String>, i64) {
  let output = command(dir, event(has_base)).output().unwrap();
  let text = stderr(&output);
  let verdicts = (0..specs.len()).filter(|id| specs[*id].0 >= 0).map(|id| {
    let marker = format!("]: {}: ", path_of(id));
    let line = text.lines().find(|line| line.contains(&marker));
    let rule = line.map_or("within", |line| line.split(['[', ']']).nth(1).unwrap());
    (id as i64, rule.to_string())
  });
  (verdicts.collect(), i64::from(output.status.code().unwrap()))
}

fn word(verdict: Verdict) -> &'static str {
  match verdict {
    | Verdict::MalformedRow => "malformed-row",
    | Verdict::NeedlessRow => "needless-row",
    | Verdict::NewRow => "new-row",
    | Verdict::RaisedRow => "raised-row",
    | Verdict::Grown => "grown-spec",
    | Verdict::LooseRow => "loose-row",
    | Verdict::TooLong => "too-long",
    | Verdict::Inherited => "inherited-overflow",
    | Verdict::Listed => "oversized-quint-spec",
    | Verdict::Within => "within",
  }
}

fn broken_view(dir: &Path, has_base: bool, fault: Fault) -> (BTreeMap<i64, String>, i64) {
  let bounds = observe(dir, has_base.then_some("HEAD^1")).unwrap();
  let split = is_unchecked_split(!bounds.shrunk.is_empty(), !bounds.added.is_empty());
  let mut green = fault == Fault::IgnoreSplit || !split;
  let mut verdicts = BTreeMap::new();
  for spec in &bounds.specs {
    let mut size = spec.size;
    let (now, cap) = (size.lines, size.cap);
    size.base = match (fault, size.base) {
      | (Fault::AcceptListedGrowth, Base::Present { lines, cap: Some(cap) }) => {
        Base::Present { lines: lines.max(now), cap: Some(cap) }
      },
      | (Fault::IgnoreGrowth, Base::Present { lines, cap: None }) if lines > 600 => {
        Base::Present { lines: lines.max(now), cap: None }
      },
      | (Fault::ExcuseWithoutBase, Base::Unknown) => Base::Present { lines: now, cap },
      | (Fault::IgnoreDeletedRow, Base::Present { lines, .. }) if cap.is_none() => Base::Present { lines, cap },
      | (Fault::AcceptNewRow, Base::Present { lines, cap: None }) => Base::Present { lines, cap },
      | (Fault::AcceptRaisedRow, Base::Present { lines, cap: Some(_) }) if cap.is_some() => {
        Base::Present { lines, cap }
      },
      | (_, base) => base,
    };
    let mut result = verdict(size);
    if fault == Fault::AcceptLooseRow && result == Verdict::LooseRow {
      result = Verdict::Listed;
    }
    green &= passes(result);
    let id = spec.path.trim_start_matches("crates/c/specs/s").trim_end_matches(".qnt").parse().unwrap();
    verdicts.insert(id, word(result).to_string());
  }
  (verdicts, i64::from(!green))
}

struct Replay {
  fault: Option<Fault>,
  view:  View,
  /// The last view, readable after `run_test` took the driver.
  last:  Rc<RefCell<View>>,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> QuintResult<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> QuintResult<()> {
    if step.action_taken == "init" {
      return Ok(());
    }
    let (has_base, base_checks, specs) = CASES[self.view.index % CASES.len()];
    let dir = repo(base_checks, specs);
    let (last_verdicts, last_exit) = match self.fault {
      | None => real_view(dir.path(), has_base, specs),
      | Some(fault) => broken_view(dir.path(), has_base, fault),
    };
    self.view = View { index: self.view.index + 1, last_verdicts, last_exit };
    self.last.replace(self.view.clone());
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (QuintResult<()>, View) {
  let view = View { index: 0, last_verdicts: BTreeMap::new(), last_exit: -1 };
  let last = Rc::new(RefCell::new(view.clone()));
  let driver = Replay { fault, view, last: Rc::clone(&last) };
  let result = run_test(driver, Config {
    test_name:  format!("quint_spec_bounds {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/quint_spec_bounds.qnt".into(),
      main:        Some("quint_spec_bounds".into()),
      init:        Some("init".into()),
      step:        Some("replay".into()),
      max_samples: Some(1),
      max_steps:   Some(CASES.len()),
      seed:        "0x2222".into(),
    },
  });
  (result, last.take())
}

#[test]
fn quint_spec_bounds_replays() {
  let (result, last) = replay(None);
  result.unwrap();
  assert_eq!(last.index, CASES.len(), "every case must replay");
}

#[test]
fn rejects_quint_spec_bounds_mutants() {
  for (fault, step, wrong, exit) in [
    (Fault::AcceptListedGrowth, 3, "oversized-quint-spec", 0),
    (Fault::IgnoreGrowth, 7, "inherited-overflow", 0),
    (Fault::ExcuseWithoutBase, 8, "inherited-overflow", 0),
    (Fault::IgnoreDeletedRow, 9, "inherited-overflow", 0),
    (Fault::AcceptNewRow, 10, "oversized-quint-spec", 0),
    (Fault::AcceptRaisedRow, 12, "oversized-quint-spec", 0),
    (Fault::AcceptLooseRow, 13, "oversized-quint-spec", 0),
    (Fault::IgnoreSplit, 19, "within", 0),
  ] {
    let (result, last) = replay(Some(fault));
    let error = format!("{:#}", result.unwrap_err());
    assert!(error.contains("State invariant failed"), "{fault:?}: {error}");
    let seen = (last.index, last.last_verdicts[&0].as_str(), last.last_exit);
    assert_eq!(seen, (step, wrong, exit), "{fault:?} must diverge at this step");
  }
}

#[test]
fn the_merge_queue_compares_with_the_change_ahead() {
  let dir = repo(true, &[(605, 0, 590, 0)]);
  let run = |base: &str| command(dir.path(), "merge_group").env("MBT_BASE_SHA", base).output().unwrap();
  let output = run("HEAD^1");
  assert_eq!(output.status.code(), Some(1));
  assert!(stderr(&output).contains("605 lines (the base has 590), 5 over the limit of 600"), "{}", stderr(&output));
  assert_eq!(run("HEAD").status.code(), Some(0));
  for base in ["", "0000000000000000000000000000000000000000"] {
    let output = run(base);
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).starts_with("quint-spec-bounds: MBT_BASE_SHA names no commit: "), "{}", stderr(&output));
  }
}

#[test]
fn main_names_the_commits_around_the_overflow() {
  let dir = repo(true, &[(590, 0, 580, 0)]);
  commit(dir.path(), &[(610, 0)], "grow s0");
  commit(dir.path(), &[(612, 0)], "grow s0 again");
  let output = command(dir.path(), "schedule").output().unwrap();
  assert_eq!(output.status.code(), Some(1));
  let text = stderr(&output);
  assert!(text.contains("s0.qnt: 612 lines, 12 over the limit of 600; "), "{text}");
  assert!(text.contains(" change (590 lines), exceeded since ") && text.contains(" grow s0 (610 lines)\n"), "{text}");
}

#[test]
fn a_shallow_clone_is_deepened_to_find_the_overflow() {
  let dir = repo(true, &[(610, 0, 590, 0)]);
  let clone = tempfile::tempdir().unwrap();
  let url = format!("file://{}", dir.path().display());
  git(clone.path(), &["clone", "-q", "--depth=1", &url, "."]);
  let run = |actions: &str| {
    let output = command(clone.path(), "schedule").env("GITHUB_ACTIONS", actions).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    stderr(&output)
  };
  assert!(run("false").contains("the fetched history has no version within the limit"));
  assert!(run("true").contains(" base (590 lines), exceeded since "));
}

#[test]
fn every_row_is_reported_on_every_run() {
  let dir = repo(true, &[(640, 650, 640, 650), (700, 700, 700, 700)]);
  let summary = dir.path().join("summary.md");
  let output = command(dir.path(), "schedule")
    .env("GITHUB_ACTIONS", "true")
    .env("GITHUB_STEP_SUMMARY", &summary)
    .output()
    .unwrap();
  assert_eq!(output.status.code(), Some(0));
  let summary = fs::read_to_string(summary).unwrap();
  for id in 0..2 {
    let line = format!("warning[oversized-quint-spec]: {}: ", path_of(id));
    assert!(stderr(&output).contains(&line) && summary.contains(&line), "{line}");
  }
  assert!(stderr(&output).contains("warnings by rule: oversized-quint-spec=2\n"));
  let stdout = String::from_utf8(output.stdout).unwrap();
  assert_eq!(stdout.lines().filter(|line| line.starts_with("::warning file=")).count(), 1, "{stdout}");
}

#[test]
fn rejects_rows_and_files_it_cannot_judge() {
  let dir = repo(true, &[(10, 0, 10, 0)]);
  for (list, reason) in [
    ("s0\n", "expected `<name> <cap>`, found \"s0\""),
    ("s0 650\ns0 700\n", "s0 has two rows"),
    ("gone 650\n", "error[orphan-row]: quint-verify/oversized-specs.lock: no spec is named gone"),
    ("# no row\n", "error[empty-list]: quint-verify/oversized-specs.lock: no spec is left"),
  ] {
    write(dir.path(), LIST, list);
    let output = command(dir.path(), "schedule").output().unwrap();
    assert_eq!(output.status.code(), Some(1), "{list:?}");
    assert!(stderr(&output).contains(reason), "{list:?}: {}", stderr(&output));
  }
  fs::remove_file(dir.path().join(LIST)).unwrap();
  write(dir.path(), "crates/d/s0.qnt", "");
  let output = command(dir.path(), "schedule").output().unwrap();
  assert!(stderr(&output).contains("crates/d/s0.qnt and crates/c/specs/s0.qnt have the same name"));
  fs::remove_file(dir.path().join("crates/d/s0.qnt")).unwrap();
  write(dir.path(), "crates/d/old_mac.qnt", &"// line\r".repeat(601));
  let output = command(dir.path(), "schedule").output().unwrap();
  assert!(stderr(&output).contains("crates/d/old_mac.qnt has a carriage return"));
  assert_eq!(output.status.code(), Some(1));
  fs::remove_file(dir.path().join("crates/d/old_mac.qnt")).unwrap();
  std::os::unix::fs::symlink("../c/specs/s0.qnt", dir.path().join("crates/d/link.qnt")).unwrap();
  let output = command(dir.path(), "schedule").output().unwrap();
  assert!(stderr(&output).contains("crates/d/link.qnt is not a regular file"));
  assert_eq!(output.status.code(), Some(1));
}

/// The check of the base judges a change that raises the ceiling and uses it at once.
#[test]
fn the_check_of_the_base_rejects_a_raised_ceiling() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let dir = tempfile::tempdir().unwrap();
  let copied: PathBuf = dir.path().join("repo");
  let status = Command::new("git").args(["init", "-q", "-b", "main"]).arg(&copied).status().unwrap();
  assert!(status.success());
  let files = Command::new("git")
    .current_dir(&root)
    .args([
      "ls-files",
      "-z",
      "-co",
      "--exclude-standard",
      "--",
      "tools",
      "scripts/quint_spec_bounds_at_base.sh",
      "rust-toolchain.toml",
    ])
    .output()
    .unwrap();
  for file in String::from_utf8(files.stdout).unwrap().split('\0').filter(|file| !file.is_empty()) {
    let target = copied.join(file);
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    if root.join(file).is_file() {
      fs::copy(root.join(file), target).unwrap();
    }
  }
  git(&copied, &["add", "-A"]);
  git(&copied, &["commit", "-q", "-m", "base"]);
  let run = || {
    let script = copied.join("scripts/quint_spec_bounds_at_base.sh");
    let output =
      Command::new("bash").arg(script).arg("HEAD^1").current_dir(&copied).env("RUNNER_TEMP", dir.path()).output();
    let output = output.unwrap();
    (output.status.code(), String::from_utf8_lossy(&output.stdout).into_owned() + &stderr(&output))
  };
  write(&copied, "notes.md", "no spec\n");
  git(&copied, &["add", "-A"]);
  git(&copied, &["commit", "-q", "-m", "docs"]);
  let (code, text) = run();
  assert_eq!((code, text.contains("no spec or list changed")), (Some(0), true), "{text}");

  let domain = copied.join("tools/xtask/quint-spec-bounds-domain/src/lib.rs");
  let source = fs::read_to_string(&domain).unwrap();
  let raised = source.replace("CEILING: u32 = 600", "CEILING: u32 = 900");
  assert_ne!(source, raised);
  fs::write(&domain, raised).unwrap();
  write(&copied, "tools/xtask/specs/long.qnt", &"// line\n".repeat(601));
  git(&copied, &["add", "-A"]);
  git(&copied, &["commit", "-q", "-m", "raise the ceiling"]);
  let (code, text) = run();
  assert_eq!(code, Some(1), "{text}");
  assert!(text.contains("error[too-long]: tools/xtask/specs/long.qnt: 601 lines, 1 over the limit of 600"), "{text}");
}
