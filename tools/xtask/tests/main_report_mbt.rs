// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of `tools/xtask/specs/main_report.qnt` (#2235).
//!
//! Every state is judged by `workflows_domain::main_report::row_fault`. The table is compiled into
//! `xtask`, so in the states whose rows are those of main the replay also takes the verdict from the
//! real `xtask check-workflows`, on a copy of the repository with the files of that state.
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  os::unix::fs::symlink,
  path::Path,
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use tempfile::TempDir;
use workflow_verify::xtask_cli;
use workflows_domain::main_report::{row_fault, RowFault, REPORT_ROWS};

const NAMES: [&str; 2] = ["fuzz.yml", "unlisted.yml"];
const STEPS: usize = 12;

fn repo_copy() -> TempDir {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let entry = entry.unwrap();
    fs::copy(entry.path(), workflows.join(entry.file_name())).unwrap();
  }
  symlink(repo.join(".github/actions"), root.path().join(".github/actions")).unwrap();
  for path in ["Cargo.toml", "Cargo.lock", "Makefile.toml", "crates", "examples", "scripts", "tools"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  root
}

/// The rows on main about a whole workflow, or those about its jobs.
fn table_rows(name: &str, jobs: bool) -> usize {
  REPORT_ROWS.iter().filter(|row| row.workflow == name && row.job.is_some() == jobs).count()
}

/// What a wrong check overlooks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Blind {
  Fault(RowFault),
  JobRows,
}

fn label(fault: Option<RowFault>) -> &'static str {
  match fault {
    | None => "none",
    | Some(RowFault::NoRow) => "no-row",
    | Some(RowFault::NoFile) => "no-file",
    | Some(RowFault::Repeated) => "repeated",
  }
}

/// What the real check says about each name.
fn check_workflows(root: &Path) -> BTreeMap<String, String> {
  let output = xtask_cli().current_dir(root).arg("check-workflows").output().unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  let faults: BTreeMap<String, String> = NAMES
    .iter()
    .map(|name| {
      let fault = match stderr.lines().find_map(|line| line.strip_prefix(&format!("{name}: "))) {
        | None => "none",
        | Some(text) if text.starts_with("the workflow has no row;") => "no-row",
        | Some(text) if text.starts_with("a row names this workflow, but the file does not exist;") => "no-file",
        | Some(text) => panic!("unexpected check-workflows failure for {name}: {text}"),
      };
      ((*name).to_owned(), fault.to_owned())
    })
    .collect();
  let passes = faults.values().all(|fault| fault == "none");
  assert_eq!(output.status.success(), passes, "check-workflows exit code against {faults:?}: {stderr}");
  faults
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct View {
  changes:  usize,
  files:    BTreeSet<String>,
  rows:     BTreeMap<String, usize>,
  job_rows: BTreeMap<String, usize>,
  faults:   BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
struct Observation {
  operation: String,
  name:      String,
  view:      View,
}

struct Replay {
  root:         TempDir,
  /// `None` for the real check.
  blind:        Option<Blind>,
  files:        BTreeSet<String>,
  rows:         BTreeMap<String, usize>,
  job_rows:     BTreeMap<String, usize>,
  real_checks:  Rc<RefCell<usize>>,
  observations: Rc<RefCell<Vec<Observation>>>,
}

impl Replay {
  fn apply(&mut self, operation: &str, name: &str) {
    let path = self.root.path().join(".github/workflows").join(name);
    match operation {
      | "add-file" => {
        fs::write(path, "name: Probe\non:\n  pull_request:\npermissions: {}\njobs: {}\n").unwrap();
        self.files.insert(name.to_owned());
      },
      | "remove-file" => {
        fs::remove_file(path).unwrap();
        self.files.remove(name);
      },
      | "add-row" => *self.rows.get_mut(name).unwrap() += 1,
      | "remove-row" => *self.rows.get_mut(name).unwrap() -= 1,
      | "add-job-row" => *self.job_rows.get_mut(name).unwrap() += 1,
      | "remove-job-row" => *self.job_rows.get_mut(name).unwrap() -= 1,
      | other => panic!("unexpected operation {other}"),
    }
  }

  fn faults(&self) -> BTreeMap<String, String> {
    let judge = |name: &str| {
      let job_rows = if self.blind == Some(Blind::JobRows) { 0 } else { self.job_rows[name] };
      row_fault(self.files.contains(name), self.rows[name], job_rows)
        .filter(|fault| self.blind != Some(Blind::Fault(*fault)))
    };
    let judged: BTreeMap<String, String> =
      NAMES.iter().map(|name| ((*name).to_owned(), label(judge(name)).to_owned())).collect();
    let on_main =
      |name: &&str| table_rows(name, false) == self.rows[*name] && table_rows(name, true) == self.job_rows[*name];
    if self.blind.is_none() && NAMES.iter().all(on_main) {
      *self.real_checks.borrow_mut() += 1;
      let real = check_workflows(self.root.path());
      assert_eq!(real, judged, "check-workflows against row_fault for {:?}", self.files);
      return real;
    }
    judged
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().expect("an observed state").view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| String::deserialize(step.nondet_picks.get(name).expect("a choice in the trace").clone());
    let changes = self.observations.borrow().len();
    let (operation, name) = if step.nondet_picks.get("operation").is_none() {
      ("init".to_owned(), String::new())
    } else {
      let (operation, name) = (pick("operation")?, pick("name")?);
      self.apply(&operation, &name);
      (operation, name)
    };
    let view = View {
      changes,
      files: self.files.clone(),
      rows: self.rows.clone(),
      job_rows: self.job_rows.clone(),
      faults: self.faults(),
    };
    self.observations.borrow_mut().push(Observation { operation, name, view });
    Ok(())
  }
}

fn replay(blind: Option<Blind>) -> (Result<()>, Vec<Observation>, usize) {
  let observations = Rc::default();
  let real_checks = Rc::default();
  let driver = Replay {
    root: repo_copy(),
    blind,
    files: BTreeSet::from(["fuzz.yml".to_owned()]),
    rows: NAMES.iter().map(|name| ((*name).to_owned(), table_rows(name, false))).collect(),
    job_rows: NAMES.iter().map(|name| ((*name).to_owned(), table_rows(name, true))).collect(),
    real_checks: Rc::clone(&real_checks),
    observations: Rc::clone(&observations),
  };
  let result = run_test(driver, Config {
    test_name:  format!("main_report {blind:?}"),
    gen_config: RunConfig {
      spec:        "specs/main_report.qnt".into(),
      main:        None,
      init:        Some("initMain".into()),
      step:        Some("replay".into()),
      max_samples: Some(1),
      max_steps:   Some(STEPS),
      seed:        "0x2235".into(),
    },
  });
  let observations = observations.borrow().clone();
  let real_checks = *real_checks.borrow();
  (result, observations, real_checks)
}

/// A check that is blind for one thing stops the replay at `step`, after `operation` on
/// "unlisted.yml", where the model reports `fault` and the check says "none".
fn assert_diverges(blind: Blind, step: usize, operation: &str, fault: RowFault) {
  let name = "unlisted.yml";
  let (result, observations, _) = replay(Some(blind));
  let error = result.expect_err("the replay of a faulty check must diverge");
  assert!(error.to_string().contains("State invariant failed"), "{blind:?}: {error:#}");
  let last = observations.last().unwrap();
  assert_eq!((observations.len() - 1, last.operation.as_str(), last.name.as_str()), (step, operation, name));
  assert_eq!(last.view.faults[name], "none", "{blind:?} faults.{name}");
  assert_eq!(row_fault(last.view.files.contains(name), last.view.rows[name], last.view.job_rows[name]), Some(fault));
}

#[test]
fn replays_main_report_trace() {
  let (result, observations, real_checks) = replay(None);
  result.expect("the check follows the model");
  assert_eq!(observations.len(), STEPS + 1);
  // The initial state, a file without a row, back to main, a row without a file, back to main.
  assert_eq!(real_checks, 5);
}

#[test]
fn accepting_a_file_without_a_row_diverges() {
  assert_diverges(Blind::Fault(RowFault::NoRow), 1, "add-file", RowFault::NoRow);
}

#[test]
fn accepting_a_repeated_row_diverges() {
  assert_diverges(Blind::Fault(RowFault::Repeated), 4, "add-row", RowFault::Repeated);
}

#[test]
fn accepting_a_row_without_a_file_diverges() {
  assert_diverges(Blind::Fault(RowFault::NoFile), 8, "remove-file", RowFault::NoFile);
}

#[test]
fn ignoring_the_rows_of_jobs_diverges() {
  assert_diverges(Blind::JobRows, 6, "add-job-row", RowFault::Repeated);
}
