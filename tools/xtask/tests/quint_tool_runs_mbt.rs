// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/quint_tool_runs.qnt` through the real `quint-tool-runs` binary and the pinned
//! quint on small specs, with negative controls (Refs #2279).

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  os::unix::fs::PermissionsExt,
  path::{Path, PathBuf},
  process::{Command, Output},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use quint_tool_runs_domain::{is_checked, verdict, Verdict};
use serde::Deserialize;
use workflow_verify::quint_tool_runs::{is_runner_input, list_tool_specs, observe_spec, tool_change, RUNNER_INPUTS};

const BIN: &str = env!("CARGO_BIN_EXE_quint-tool-runs");

#[derive(Clone, Copy)]
struct Spec {
  selected: bool,
  readable: bool,
  main:     usize,
  other:    usize,
  unnamed:  usize,
  failing:  usize,
}

const fn spec(selected: bool, main: usize, other: usize, unnamed: usize, failing: usize) -> Spec {
  Spec { selected, readable: true, main, other, unnamed, failing }
}

/// `cases` of the spec, in its order: whether the event is a pull request, whether the runner
/// changed, and the specs.
const CASES: &[(bool, bool, &[Spec])] = &[
  (true, false, &[spec(false, 0, 0, 0, 1)]),
  (true, false, &[spec(true, 2, 0, 0, 0), spec(false, 0, 0, 0, 1)]),
  (false, false, &[spec(true, 1, 0, 0, 0), spec(false, 2, 0, 0, 0)]),
  (false, false, &[spec(false, 1, 0, 0, 0), spec(false, 1, 0, 0, 1)]),
  (true, false, &[spec(true, 0, 2, 0, 0)]),
  (true, false, &[spec(true, 1, 0, 1, 0)]),
  (true, false, &[spec(true, 0, 0, 0, 0)]),
  (false, false, &[Spec { readable: false, ..spec(true, 1, 0, 0, 0) }]),
  (false, false, &[spec(true, 0, 1, 1, 1)]),
  (true, true, &[spec(false, 1, 0, 0, 0), spec(false, 1, 0, 0, 1)]),
];

/// A runner with one defect, built from the same parts as the real one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// Checks only the changed specs outside a pull request too.
  ChangedOnlyEverywhere,
  /// Checks only the changed specs when a pull request changes the runner.
  IgnoreRunnerChange,
  /// Looks only at the runs of the main module.
  MainModuleOnly,
  /// Trusts the exit code of `quint test` and does not compare the run names.
  TrustExitCode,
  /// Accepts a spec that defines no run.
  AcceptNoRun,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  index:         usize,
  last_verdicts: BTreeMap<i64, String>,
  last_exit:     i64,
}

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

fn write(dir: &Path, path: &str, text: &str) {
  let file = dir.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn commit(dir: &Path, message: &str) {
  for args in [&["add", "-A"][..], &["commit", "-q", "--allow-empty", "-m", message][..]] {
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
}

fn path_of(id: usize) -> String {
  format!("tools/t{id}/specs/s{id}.qnt")
}

fn source(id: usize, spec: Spec, start: i64) -> String {
  let runs = |prefix: &str, suffix: &str, count: usize, expected: i64| -> String {
    (0..count).map(|n| format!("  run {prefix}{n}{suffix} = init.expect(x == {expected})\n")).collect()
  };
  let machine = format!("  var x: int\n  action init = x' = {start}\n  action step = x' = x\n");
  let mut text = format!(
    "module s{id} {{\n{machine}{}{}{}}}\n",
    runs("good", "Test", spec.main, start),
    runs("unnamed", "", spec.unnamed, start),
    runs("bad", "Test", spec.failing, start + 1),
  );
  if spec.other > 0 {
    text.push_str(&format!("module s{id}_runs {{\n{machine}{}}}\n", runs("other", "Test", spec.other, start)));
  }
  if !spec.readable {
    text.push_str("module broken {\n");
  }
  text
}

/// A repository whose head changes the selected specs, using the quint of this repository.
fn build_repo(dir: &Path, specs: &[Spec]) {
  assert!(Command::new("git").current_dir(dir).args(["init", "-q"]).status().unwrap().success());
  write(dir, ".gitignore", "node_modules\n");
  let bin = dir.join("node_modules/.bin");
  fs::create_dir_all(&bin).unwrap();
  std::os::unix::fs::symlink(repo_root().join("node_modules/.bin/quint"), bin.join("quint")).unwrap();
  for start in [0, 1] {
    for (id, spec) in specs.iter().enumerate() {
      if start == 0 || spec.selected {
        write(dir, &path_of(id), &source(id, *spec, start));
      }
    }
    commit(dir, "change the selected specs");
  }
}

fn run_bin(dir: &Path, args: &[&str]) -> Output {
  Command::new(BIN).current_dir(dir).args(args).output().unwrap()
}

/// The verdict word and the rest of the line the binary printed for each spec.
fn printed(output: &Output) -> BTreeMap<String, String> {
  let text = [output.stdout.as_slice(), output.stderr.as_slice()].concat();
  let lines = String::from_utf8(text).unwrap();
  let results = lines.lines().filter_map(|line| line.strip_prefix("quint-tool-runs: ")?.split_once(".qnt: "));
  results.map(|(spec, result)| (format!("{spec}.qnt"), result.to_string())).collect()
}

fn event(pull_request: bool) -> &'static str {
  if pull_request {
    "pull_request"
  } else {
    "schedule"
  }
}

fn real_view(dir: &Path, pull_request: bool, specs: &[Spec]) -> (BTreeMap<i64, String>, i64) {
  let output = run_bin(dir, &["--event", event(pull_request)]);
  let results = printed(&output);
  let verdicts: BTreeMap<i64, String> = (0..specs.len())
    .filter_map(|id| {
      let result = results.get(&path_of(id))?;
      let word = result.split([':', ' ']).next().unwrap();
      Some((id as i64, word.to_string()))
    })
    .collect();
  assert_eq!(verdicts.len(), results.len(), "a result names an unknown spec: {results:?}");
  (verdicts, i64::from(output.status.code().unwrap()))
}

fn broken_view(dir: &Path, pull_request: bool, specs: &[Spec], fault: Fault) -> (BTreeMap<i64, String>, i64) {
  let change = tool_change(dir, "HEAD^1").unwrap();
  let runner_changed = change.runner && fault != Fault::IgnoreRunnerChange;
  let mut verdicts = BTreeMap::new();
  for id in 0..specs.len() {
    let path = path_of(id);
    if !is_checked(pull_request || fault == Fault::ChangedOnlyEverywhere, runner_changed, change.specs.contains(&path))
    {
      continue;
    }
    let scratch = tempfile::tempdir().unwrap();
    let mut observed = observe_spec(dir, &path, scratch.path()).unwrap();
    if fault == Fault::MainModuleOnly {
      observed.defined.retain(|(module, _)| *module == format!("s{id}"));
    }
    let mut facts = observed.facts();
    facts.all_ran |= fault == Fault::TrustExitCode;
    facts.defines_run |= fault == Fault::AcceptNoRun;
    let word = match verdict(facts) {
      | Verdict::Unreadable => "unreadable",
      | Verdict::NoRun => "no-run",
      | Verdict::NotExecuted => "not-executed",
      | Verdict::Failed => "failed",
      | Verdict::Passed => "passed",
    };
    verdicts.insert(id as i64, word.to_string());
  }
  let exit = i64::from(!verdicts.values().all(|word| word == "passed"));
  (verdicts, exit)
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
    let (pull_request, runner_changed, specs) = CASES[self.view.index % CASES.len()];
    let dir = tempfile::tempdir().unwrap();
    build_repo(dir.path(), specs);
    if runner_changed {
      write(dir.path(), "package-lock.json", "{}\n");
      commit(dir.path(), "change the pinned quint");
    }
    let (last_verdicts, last_exit) = match self.fault {
      | None => real_view(dir.path(), pull_request, specs),
      | Some(fault) => broken_view(dir.path(), pull_request, specs, fault),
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
    test_name:  format!("quint_tool_runs {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/quint_tool_runs.qnt".into(),
      main:        Some("quint_tool_runs".into()),
      init:        Some("init".into()),
      step:        Some("replay".into()),
      max_samples: Some(1),
      max_steps:   Some(CASES.len()),
      seed:        "0x2279".into(),
    },
  });
  (result, last.take())
}

#[test]
fn quint_tool_runs_replays() {
  let (result, last) = replay(None);
  result.unwrap();
  assert_eq!(last.index, CASES.len(), "every case must replay");
}

#[test]
fn rejects_quint_tool_runs_mutants() {
  let verdicts = |entries: &[(i64, &str)]| -> BTreeMap<i64, String> {
    entries.iter().map(|(id, word)| (*id, word.to_string())).collect()
  };
  for (fault, step, wrong) in [
    (Fault::ChangedOnlyEverywhere, 3, verdicts(&[(0, "passed")])),
    (Fault::IgnoreRunnerChange, 10, verdicts(&[])),
    (Fault::MainModuleOnly, 5, verdicts(&[(0, "no-run")])),
    (Fault::TrustExitCode, 6, verdicts(&[(0, "passed")])),
    (Fault::AcceptNoRun, 7, verdicts(&[(0, "passed")])),
  ] {
    let (result, last) = replay(Some(fault));
    let error = format!("{:#}", result.unwrap_err());
    assert!(error.contains("State invariant failed"), "{fault:?}: {error}");
    assert_eq!((last.index, last.last_verdicts), (step, wrong), "{fault:?} must diverge at this step");
  }
}

/// A spec under `tools/` that the program does not find would never be executed.
#[test]
fn every_tracked_tools_spec_is_picked_up() {
  let root = repo_root();
  let output = Command::new("git").current_dir(&root).args(["ls-files", "-z", "--", "tools"]).output().unwrap();
  assert!(output.status.success());
  let tracked = String::from_utf8(output.stdout).unwrap();
  let tracked: BTreeSet<&str> = tracked.split('\0').filter(|path| path.ends_with(".qnt")).collect();
  let found = list_tool_specs(&root).unwrap();
  let found: BTreeSet<&str> = found.iter().map(String::as_str).collect();
  let missed: Vec<_> = tracked.difference(&found).collect();
  assert!(!tracked.is_empty() && missed.is_empty(), "quint-tool-runs does not pick up {missed:?}");
}

#[test]
fn names_the_run_that_was_not_executed_or_failed() {
  let dir = tempfile::tempdir().unwrap();
  build_repo(dir.path(), &[spec(true, 1, 0, 1, 0), spec(true, 1, 0, 0, 1)]);
  let output = run_bin(dir.path(), &["--event", "pull_request"]);
  assert_eq!(output.status.code(), Some(1));
  let results = printed(&output);
  assert!(results[&path_of(0)].starts_with("not-executed: s0::unnamed0 "), "{results:?}");
  assert_eq!(results[&path_of(1)], "failed: s1::bad0Test");
  let stderr = String::from_utf8(output.stderr).unwrap();
  assert!(stderr.contains("node_modules/.bin/quint test --main=s1 --seed=0x"), "no command to reproduce: {stderr}");
}

#[test]
fn an_edited_import_selects_the_importing_spec() {
  let dir = tempfile::tempdir().unwrap();
  build_repo(dir.path(), &[spec(false, 1, 0, 0, 0)]);
  let importer = "module b {\n  import lib.*\n    from \"./lib\"\n  var x: int\n  action init = x' = K\n  run aTest = init.expect(x == K)\n}\n";
  write(dir.path(), "tools/t9/specs/b.qnt", importer);
  write(dir.path(), "tools/t9/specs/lib.qnt", "module lib { pure val K = 1 }\n");
  commit(dir.path(), "base");
  write(dir.path(), "tools/t9/specs/lib.qnt", "module lib { pure val K = 2 }\n");
  commit(dir.path(), "edit the library");
  let selected = tool_change(dir.path(), "HEAD^1").unwrap().specs;
  assert_eq!(selected, BTreeSet::from(["tools/t9/specs/b.qnt".to_string(), "tools/t9/specs/lib.qnt".to_string()]));
}

#[test]
fn refuses_an_unreadable_base_and_a_tree_without_specs() {
  let dir = tempfile::tempdir().unwrap();
  build_repo(dir.path(), &[]);
  let output = run_bin(dir.path(), &["--event", "schedule"]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(String::from_utf8_lossy(&output.stderr), "quint-tool-runs: no .qnt file under tools/\n");

  let status = Command::new("git").current_dir(dir.path()).args(["checkout", "-q", "HEAD^1"]).status().unwrap();
  assert!(status.success());
  let output = run_bin(dir.path(), &["--event", "pull_request"]);
  assert_eq!(output.status.code(), Some(1));
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(stderr.starts_with("quint-tool-runs: cannot diff HEAD^1 against HEAD"), "{stderr}");
}

#[test]
fn rejects_unknown_arguments() {
  for args in [&[][..], &["--event"], &["--event", ""], &["--list", "extra"], &["--root"]] {
    let output = run_bin(&repo_root(), args);
    assert_eq!(output.status.code(), Some(2), "{args:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("quint-tool-runs: usage: "), "{stderr}");
  }
}

/// A renamed file would silently stop selecting every spec.
#[test]
fn every_runner_input_is_tracked() {
  let output = Command::new("git").current_dir(repo_root()).args(["ls-files", "-z"]).output().unwrap();
  let tracked = String::from_utf8(output.stdout).unwrap();
  for input in RUNNER_INPUTS {
    let found = tracked.split('\0').any(|path| path == *input || (input.ends_with('/') && path.starts_with(input)));
    assert!(found, "{input} names no tracked file");
  }
  assert!(is_runner_input("patches/@informalsystems+quint+0.35.0.patch"));
  assert!(!is_runner_input("tools/xtask/src/bin/quint-pr-specs.rs"));
}

/// quint can report every run as passed and still end with an error.
#[test]
fn a_nonzero_exit_of_quint_test_fails_although_every_run_passed() {
  let dir = tempfile::tempdir().unwrap();
  build_repo(dir.path(), &[spec(true, 1, 0, 0, 0)]);
  let quint = dir.path().join("node_modules/.bin/quint");
  fs::remove_file(&quint).unwrap();
  let real = repo_root().join("node_modules/.bin/quint");
  fs::write(&quint, format!("#!/usr/bin/env bash\n'{}' \"$@\"\n[ \"$1\" != test ]\n", real.display())).unwrap();
  fs::set_permissions(&quint, fs::Permissions::from_mode(0o755)).unwrap();
  let output = run_bin(dir.path(), &["--event", "schedule"]);
  assert_eq!(printed(&output)[&path_of(0)], "failed: quint test did not exit 0");
  assert_eq!(output.status.code(), Some(1));
}

/// The step runs on shard 2 of the mbt part. Without that shard it would never start.
#[test]
fn ci_keeps_the_shard_that_runs_the_step() {
  for event in ["pull_request", "schedule", "workflow_dispatch"] {
    let output = Command::new("python3")
      .current_dir(repo_root())
      .env_remove("GITHUB_OUTPUT")
      .args(["scripts/ci_quint_parts.py", "--event", event, "--base-ref", "main"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let matrix = stdout.lines().find_map(|line| line.strip_prefix("matrix=")).unwrap();
    let matrix: serde_json::Value = serde_json::from_str(matrix).unwrap();
    let kept = matrix.as_array().unwrap().iter().any(|entry| entry["part"] == "mbt" && entry["shard"] == 2);
    assert!(kept, "{event} runs no shard 2 of the mbt part, so quint-tool-runs never starts: {matrix}");
  }
}

#[test]
fn an_incomparable_spec_is_reported_under_this_programs_name() {
  let dir = tempfile::tempdir().unwrap();
  build_repo(dir.path(), &[spec(false, 1, 0, 0, 0)]);
  write(dir.path(), &path_of(0), "module s0 { /* unterminated\n");
  commit(dir.path(), "break the spec");
  let output = run_bin(dir.path(), &["--event", "pull_request"]);
  let stderr = String::from_utf8(output.stderr).unwrap();
  let note = format!("quint-tool-runs: {} cannot be compared (full check): ", path_of(0));
  assert!(stderr.contains(&note) && !stderr.contains("quint-pr-specs"), "{stderr}");
}
