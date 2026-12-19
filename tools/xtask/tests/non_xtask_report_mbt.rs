// SPDX-License-Identifier: Apache-2.0
use std::{
  cell::RefCell,
  fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::Value;
use tempfile::{tempdir, TempDir};
use xtask_domain::script_report::{exit_code, outcome};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  MissingWarning,
  MissingAnalysisFailure,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  action_name: String,
  warnings:    Vec<String>,
  error:       String,
  status:      i32,
}

struct Observation {
  view:   View,
  stdout: String,
  stderr: String,
}

struct Replay {
  repository:   TempDir,
  observations: Rc<RefCell<Vec<Observation>>>,
  fault:        Option<Fault>,
}

fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "-j2", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .expect("build the xtask report command");
    assert!(output.status.success(), "build report command: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("xtask report executable")
  })
}

fn git(root: &Path, args: &[&str]) -> String {
  let output = Command::new("git")
    .args(["-c", "user.name=Report Test", "-c", "user.email=report@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .current_dir(root)
    .output()
    .unwrap();
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).unwrap().trim_end().to_owned()
}

fn commit(root: &Path) {
  git(root, &["add", "-A"]);
  git(root, &["commit", "-qm", "Update lint fixture"]);
}

impl Replay {
  fn prepare_snapshot(&self, action: &str) -> String {
    let root = self.repository.path();
    match action {
      | "init" => {
        git(root, &["init", "-q", "--template=", "--object-format=sha1"]);
        for directory in ["scripts", "tools", "docs"] {
          fs::create_dir(root.join(directory)).unwrap();
        }
        fs::write(root.join("scripts/legacy.py"), "def value():\n    return 1\n").unwrap();
        fs::write(root.join("tools/helper.PY"), "def helper():\n    return 2\n").unwrap();
        fs::write(root.join("docs/legacy.py.md"), "Example from scripts/legacy.py\n").unwrap();
        fs::write(root.join("docs/documentation.py"), "# Python example for a guide\n").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("../docs/documentation.py", root.join("scripts/redirect.py")).unwrap();
        commit(root);
      },
      | "unchanged" if self.fault != Some(Fault::MissingWarning) => {},
      | "unchanged" | "migrated" => {
        fs::remove_file(root.join("scripts/legacy.py")).unwrap();
        fs::write(root.join("tools/legacy.rs"), "fn value() -> u8 { 1 }\n").unwrap();
        commit(root);
      },
      | "partial" if self.fault == Some(Fault::MissingAnalysisFailure) => {},
      | "partial" => {
        fs::write(root.join("tools/another.py"), "def another():\n    return 3\n").unwrap();
        commit(root);
        let blob = git(root, &["rev-parse", "HEAD:tools/another.py"]);
        fs::remove_file(root.join(".git/objects").join(&blob[..2]).join(&blob[2..])).unwrap();
      },
      | "damaged" => return "ffffffffffffffffffffffffffffffffffffffff".to_owned(),
      | "clean" if root.join("tools/helper.PY").is_file() => {
        for path in ["tools/another.py", "tools/helper.PY"] {
          fs::remove_file(root.join(path)).unwrap();
        }
        commit(root);
      },
      | "clean" => {},
      | _ => panic!("unexpected report action {action}"),
    }
    git(root, &["rev-parse", "HEAD"])
  }

  fn observe(&mut self, action: &str) {
    let commit = self.prepare_snapshot(action);
    let output = Command::new(cli())
      .args(["non-xtask-report", "--commit", &commit])
      .current_dir(self.repository.path())
      .output()
      .expect("run the xtask report command");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    let warnings: Vec<_> =
      stdout.lines().filter_map(|line| line.strip_prefix("warning: ").map(str::to_owned)).collect();
    let error = stderr.trim_end().strip_prefix("error: non-xtask analysis: ").unwrap_or(stderr.trim_end());
    let error = error.split_once(" (").map_or(error, |(reason, _)| reason);
    let status = output.status.code().unwrap();
    let domain_status = i32::from(exit_code(outcome(error.is_empty(), !warnings.is_empty())));
    assert_eq!(status, domain_status, "{action}: exit for warnings {warnings:?} and stderr {stderr:?}");
    let view = View { action_name: action.to_owned(), warnings, error: error.to_owned(), status };
    self.observations.borrow_mut().push(Observation { view, stdout, stderr });
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().unwrap().view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> Result<()> {
    self.observe(&step.action_taken);
    Ok(())
  }
}

fn replay(fault: Option<Fault>) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let driver = Replay { repository: tempdir().unwrap(), observations: Rc::default(), fault };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("non-xtask report {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/non_xtask_report.qnt".into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(6),
      seed:        "0x1637".into(),
    },
  });
  (result, observations)
}

#[test]
fn replays_recurring_reports() {
  let (result, observations) = replay(None);
  result.unwrap();
  let observations = observations.borrow();
  assert_eq!(observations.len(), 7, "every report action runs the real command");
  assert_eq!(observations[0].stdout, observations[1].stdout, "unchanged report output");
  assert_eq!(observations[0].stderr, observations[1].stderr, "unchanged report errors");
  let stdout = &observations[0].stdout;
  for guidance in ["makers ci-<task>", "Makefile.toml", "Rust xtask", "Lean 4", "Quint Verify", "positive and negative"]
  {
    assert!(stdout.contains(guidance), "init report omitted migration guidance {guidance}: {stdout}");
  }
  assert!(stdout.lines().any(|line| line == "Non-xtask CI and tooling warnings: 2"), "init count: {stdout}");
  assert!(
    observations[4].stderr.contains("ffffffffffffffffffffffffffffffffffffffff"),
    "damaged commit: {}",
    observations[4].stderr
  );
}

#[test]
fn rejects_missing_unchanged_warning() {
  let (result, observations) = replay(Some(Fault::MissingWarning));
  let error = result.expect_err("step 1 unchanged must detect the missing Python warning");
  assert!(error.to_string().contains("State invariant failed"), "step 1 unchanged warnings: {error}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 2, "first divergence must occur at step 1 unchanged");
  let view = &observations[1].view;
  assert_eq!(view.action_name, "unchanged", "step 1 warning comparison action");
  assert_eq!(view.warnings, ["tools/helper.PY:1: Python source"], "step 1 unchanged lost scripts/legacy.py:1");
  assert_eq!(view.status, 0, "step 1 unchanged exit with the remaining warning");
}

#[test]
fn rejects_missing_analysis_failure() {
  let (result, observations) = replay(Some(Fault::MissingAnalysisFailure));
  let error = result.expect_err("step 3 partial must detect the masked analysis error");
  assert!(error.to_string().contains("State invariant failed"), "step 3 partial exit and analysis error: {error}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 4, "first divergence must occur at step 3 partial");
  let view = &observations[3].view;
  assert_eq!(view.action_name, "partial", "step 3 failure comparison action");
  assert_eq!(view.status, 0, "step 3 partial lost the exit 2 for unavailable tools/another.py");
  assert_eq!(view.error, "", "step 3 partial lost the unavailable tools/another.py diagnostic");
  assert_eq!(view.warnings, ["tools/helper.PY:1: Python source"], "step 3 partial warning still printed");
}
