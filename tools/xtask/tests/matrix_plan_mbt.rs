// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! Replays `tools/xtask/specs/boundary/matrix_plan_boundary.qnt` on `xtask matrix-plan`, on
//! `check_domain::matrix_plan`, and on the join of each planned matrix of `ci.yml`: the job
//! `<matrix>-gate`, or for `check-tests-workspace` the first check of `check-tests`.
//!
//! The command gets the variable of the model, and the domain the weights of the model, because
//! the command reads the weights of the repository. The script of the gate job runs with bash and
//! gets the outputs of the plan. What GitHub does between them is played here: the result of a
//! matrix, and the `if` of the gate job, whose text `xtask check-workflows` fixes. A negative
//! control takes one rule away.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
  process::Command,
  rc::Rc,
};

use check_domain::matrix_plan::{assign, heaviest, size, total, Item, MatrixSize, Setting as Variable, BUDGET};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use workflow_verify::xtask_cli;

#[path = "merge_group_gate/step_script.rs"]
mod step_script;
use step_script::extract_gate_script;

const SPEC: &str = "specs/boundary/matrix_plan_boundary.qnt";
const MAIN: &str = "matrix_plan_boundary";
const SEED: &str = "0x2177";
const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
/// The planned matrices of `ci.yml`, with their variables.
const JOBS: [(&str, &str); 3] = [
  ("check-tests-workspace", "CHECK_TESTS_WORKSPACE_SHARDS"),
  ("check-tools", "CHECK_TOOLS_SHARDS"),
  ("itf-mbt", "ITF_MBT_SHARDS"),
];
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("theWeightsGiveTheNumberTest", 30),
  ("partsGoToTheLightestShardTest", 13),
  ("everyAllowedNumberTest", 19),
  ("otherValuesAreRefusedTest", 18),
  ("oneBadShardFailsTheRunTest", 13),
  ("lostShardFailsTheRunTest", 12),
];

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  Unset,
  Digits(i64),
  Text(String),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  Waiting,
  Success,
  Failure,
  Cancelled,
  Skipped,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Split {
  count:  u32,
  matrix: BTreeSet<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Plan {
  Unplanned,
  Refused,
  Planned(Split),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Matrix {
  weights: Vec<u64>,
  setting: Setting,
  plan:    Plan,
  owners:  BTreeMap<usize, u32>,
  ended:   BTreeMap<u32, Outcome>,
  gate:    Outcome,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  matrix: Matrix,
}

/// A rule that the plan or the workflow under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  NumberRoundedUp,
  RunnersNotShared,
  PartsInTurn,
  MatrixNotCompared,
  ShardResultsIgnored,
}

/// The script of the gate job, without the rule that `fault` takes away.
fn gate_script(job: &str, fault: Option<Fault>) -> String {
  let script = extract_gate_script("ci.yml", &format!("Require every {job} shard"));
  let rule = match fault {
    | Some(Fault::MatrixNotCompared) => " || \"$SHARDS_JSON\" != \"$shards\"",
    | Some(Fault::ShardResultsIgnored) => " || \"$TESTS_RESULT\" != success",
    | Some(Fault::NumberRoundedUp | Fault::RunnersNotShared | Fault::PartsInTurn) | None => return script,
  };
  assert_eq!(script.matches(rule).count(), 1, "the script has the rule `{rule}` once");
  script.replace(rule, "")
}

/// How a step ended, what it printed, and the outputs that it left.
struct Ran {
  success: bool,
  printed: String,
  outputs: BTreeMap<String, String>,
}

/// Runs a command that has the file `outputs` for its outputs.
fn run_step(mut command: Command, outputs: &Path) -> Ran {
  fs::write(outputs, "").unwrap();
  let ran = command.output().unwrap();
  let left = fs::read_to_string(outputs).unwrap();
  let pair = |line: &str| line.split_once('=').map(|(name, value)| (name.to_owned(), value.to_owned()));
  Ran {
    success: ran.status.success(),
    printed: String::from_utf8([ran.stdout, ran.stderr].concat()).unwrap(),
    outputs: left.lines().map(|line| pair(line).unwrap_or_else(|| panic!("no output: {line}"))).collect(),
  }
}

/// The step of the job `matrix-plan`, with `text` as the value of `variable`.
fn run_plan(variable: &str, text: &str) -> Ran {
  let files = tempfile::tempdir().unwrap();
  let outputs = files.path().join("outputs");
  let mut command = xtask_cli();
  command.args(["matrix-plan", "--github-output"]).arg(&outputs).current_dir(ROOT);
  JOBS.iter().for_each(|(_, other)| {
    command.env_remove(other);
  });
  command.env(variable, text);
  run_step(command, &outputs)
}

/// The step of a gate job, run as `shell: bash` does.
fn run_gate(script: &str, result: &str, count: &str, shards: &str) -> Ran {
  let files = tempfile::tempdir().unwrap();
  let outputs = files.path().join("outputs");
  let mut command = Command::new("bash");
  command
    .args(["--noprofile", "--norc", "-eo", "pipefail", "-c", script])
    .current_dir(files.path())
    .env("GITHUB_OUTPUT", &outputs)
    .envs([("TESTS_RESULT", result), ("SHARD_COUNT", count), ("SHARDS_JSON", shards)]);
  run_step(command, &outputs)
}

fn items(weights: &[u64]) -> Vec<Item> {
  weights.iter().map(|weight| Item { weight: *weight, shard: 0 }).collect()
}

type Log = Rc<RefCell<Vec<(String, Matrix)>>>;

struct Replay {
  job:      &'static str,
  variable: &'static str,
  fault:    Option<Fault>,
  gate:     String,
  /// The outputs `<job>-shard-count` and `<job>-shards-json`.
  count:    String,
  shards:   String,
  /// The shard that the domain gives each part.
  assigned: Vec<u32>,
  matrix:   Matrix,
  log:      Log,
}

impl Replay {
  fn new((job, variable): (&'static str, &'static str), fault: Option<Fault>, log: &Log) -> Self {
    Self {
      job,
      variable,
      fault,
      gate: gate_script(job, fault),
      count: String::new(),
      shards: String::new(),
      assigned: Vec::new(),
      matrix: Self::before(Setting::Unset, Vec::new(), Plan::Unplanned),
      log: Rc::clone(log),
    }
  }

  fn before(setting: Setting, weights: Vec<u64>, plan: Plan) -> Matrix {
    let owners = (0..=8).map(|part| (part, 0)).collect();
    let ended = (1..=16).map(|shard| (shard, Outcome::Waiting)).collect();
    Matrix { weights, setting, plan, owners, ended, gate: Outcome::Waiting }
  }

  fn started(&self) -> BTreeSet<u32> {
    match &self.matrix.plan {
      | Plan::Planned(split) => split.matrix.clone(),
      | Plan::Refused | Plan::Unplanned => BTreeSet::new(),
    }
  }

  /// The size that the weights of the model give.
  fn automatic(&self, weights: &[u64]) -> MatrixSize {
    let items = items(weights);
    if self.fault == Some(Fault::RunnersNotShared) {
      return MatrixSize::at_least(total(&items).div_ceil(BUDGET.max(heaviest(&items))));
    }
    size(Variable::Automatic, &items, BUDGET).expect("the weights always give a size")
  }

  /// The size that the command gives for the text of a variable, or `None` when it refuses it.
  fn read_variable(&mut self, text: &str) -> Option<MatrixSize> {
    let ran = run_plan(self.variable, text);
    if !ran.success {
      assert_eq!(ran.outputs, BTreeMap::new(), "a refused value leaves no output");
      let refusal = format!("::error::The repository variable {} is ", self.variable);
      assert!(ran.printed.contains(&refusal), "{}", ran.printed);
      return None;
    }
    self.count = ran.outputs[&format!("{}-shard-count", self.job)].clone();
    self.shards = ran.outputs[&format!("{}-shards-json", self.job)].clone();
    Some(MatrixSize::of(self.count.parse().unwrap()).unwrap_or_else(|| panic!("{} shards", self.count)))
  }

  fn plan_matrix(&mut self, setting: Setting, weights: Vec<u64>) {
    let size = match &setting {
      | Setting::Unset => {
        let size = self.automatic(&weights);
        self.count = size.number().to_string();
        self.shards = serde_json::to_string(&(1..=size.number()).collect::<Vec<_>>()).unwrap();
        Some(size)
      },
      | Setting::Digits(3) if self.fault == Some(Fault::NumberRoundedUp) => self.read_variable("4"),
      | Setting::Digits(number) => self.read_variable(&number.to_string()),
      | Setting::Text(text) => self.read_variable(text),
    };
    let plan = size.map_or(Plan::Refused, |size| {
      let matrix: Vec<u32> = serde_json::from_str(&self.shards).unwrap();
      Plan::Planned(Split { count: size.number(), matrix: matrix.into_iter().collect() })
    });
    self.assigned = size.map_or_else(Vec::new, |size| self.assign(&weights, size));
    self.matrix = Self::before(setting, weights, plan);
  }

  fn assign(&self, weights: &[u64], size: MatrixSize) -> Vec<u32> {
    if self.fault == Some(Fault::PartsInTurn) {
      return (1..=size.number()).cycle().take(weights.len()).collect();
    }
    let mut items = items(weights);
    assign(&mut items, size);
    items.iter().map(|item| item.shard).collect()
  }

  fn lose_shard(&mut self, lost: u32) {
    let Plan::Planned(split) = &mut self.matrix.plan else { panic!("no matrix") };
    assert!(split.matrix.remove(&lost));
    self.shards = serde_json::to_string(&split.matrix).unwrap();
  }

  fn run_shards(&mut self, bad: u32, outcome: Outcome) {
    for shard in self.started() {
      self.matrix.ended.insert(shard, if shard == bad { outcome } else { Outcome::Success });
    }
  }

  /// `needs.<job>.result`. Without a shard the job is skipped.
  fn matrix_result(&self) -> &'static str {
    let outcomes: Vec<_> = self.started().iter().map(|shard| self.matrix.ended[shard]).collect();
    if outcomes.contains(&Outcome::Failure) {
      "failure"
    } else if outcomes.contains(&Outcome::Cancelled) {
      "cancelled"
    } else if !outcomes.is_empty() && outcomes.iter().all(|outcome| *outcome == Outcome::Success) {
      "success"
    } else {
      "skipped"
    }
  }

  fn join_shards(&mut self) {
    let result = self.matrix_result();
    let starts = result == "success" || self.fault == Some(Fault::ShardResultsIgnored);
    self.matrix.gate = if !starts {
      Outcome::Skipped
    } else {
      let ran = run_gate(&self.gate, result, &self.count, &self.shards);
      let joined = ran.outputs.get("result").map(String::as_str);
      assert_eq!(ran.success, joined == Some("success"), "{}", ran.printed);
      if ran.success {
        Outcome::Success
      } else {
        Outcome::Failure
      }
    };
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).cloned();
  let value = value.unwrap_or_else(|| panic!("{}: no argument `{name}`", step.action_taken));
  T::deserialize(value).unwrap_or_else(|err| panic!("{}: {name}: {err}", step.action_taken))
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self { matrix: driver.matrix.clone() })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Init" => self.matrix = Self::before(Setting::Unset, Vec::new(), Plan::Unplanned),
      | "PlanMatrix" => self.plan_matrix(pick(step, "setting"), pick(step, "weights")),
      | "AssignPart" => {
        let part = pick(step, "part");
        self.matrix.owners.insert(part, self.assigned[part]);
      },
      | "LoseShard" => self.lose_shard(pick(step, "shard")),
      | "RunShards" => self.run_shards(pick(step, "shard"), pick(step, "outcome")),
      | "JoinShards" => self.join_shards(),
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.matrix.clone()));
    Ok(())
  }
}

/// Replays one named run on one matrix, or random walks for `init`.
fn replay(job: (&'static str, &'static str), name: &str, fault: Option<Fault>) -> (Result<()>, Vec<(String, Matrix)>) {
  let log = Log::default();
  let driver = Replay::new(job, fault, &log);
  let test_name = format!("{MAIN} {name} {} {fault:?}", job.0);
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(16),
      max_steps: Some(30),
      seed,
    };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result, log)
}

/// The step at which the replay of `run` stops under `fault`, with the matrix of the model and that
/// of the driver. The step is the same for every job.
fn divergence(run: &str, fault: Fault) -> (usize, String, Matrix, Matrix) {
  let stops = JOBS.map(|job| {
    let (clean, wanted) = replay(job, run, None);
    clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err:#}"));
    let (result, log) = replay(job, run, Some(fault));
    let error = result.expect_err("a plan or a gate without the rule must not match the model");
    assert!(error.to_string().contains("State invariant failed"), "{fault:?} on {run}: {error:#}");
    let step = log.len() - 1;
    (step, log[step].0.clone(), wanted[step].1.clone(), log[step].1.clone())
  });
  assert!(stops.iter().all(|stop| *stop == stops[0]), "{stops:?}");
  let [stop, ..] = stops;
  stop
}

#[test]
fn replays_every_run_and_random_walks_on_each_matrix() {
  for job in JOBS {
    for (run, states) in RUNS {
      let (result, log) = replay(job, run, None);
      result.unwrap_or_else(|err| panic!("{} {run}: {err:#}", job.0));
      assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    }
    let (result, log) = replay(job, "init", None);
    result.unwrap_or_else(|err| panic!("{} random walks: {err:#}", job.0));
    assert_eq!(log.len(), 16 * 31);
    for gate in [Outcome::Success, Outcome::Failure, Outcome::Skipped] {
      assert!(log.iter().any(|(_, matrix)| matrix.gate == gate), "the gate job never ends as {gate:?}");
    }
  }
}

#[test]
fn accept_a_rounded_number_diverges() {
  let (step, action, wanted, got) = divergence("otherValuesAreRefusedTest", Fault::NumberRoundedUp);
  assert_eq!((step, action.as_str()), (1, "PlanMatrix"));
  assert_eq!(wanted.plan, Plan::Refused);
  assert_eq!(got.plan, Plan::Planned(Split { count: 4, matrix: [1, 2, 3, 4].into() }));
}

#[test]
fn accept_more_than_the_share_of_the_runners_diverges() {
  let (step, action, wanted, got) = divergence("theWeightsGiveTheNumberTest", Fault::RunnersNotShared);
  assert_eq!((step, action.as_str()), (29, "PlanMatrix"));
  assert_eq!(wanted.plan, Plan::Planned(Split { count: 8, matrix: (1..=8).collect() }));
  assert_eq!(got.plan, Plan::Planned(Split { count: 16, matrix: (1..=16).collect() }));
}

#[test]
fn accept_parts_in_turn_diverges() {
  let (step, action, wanted, got) = divergence("partsGoToTheLightestShardTest", Fault::PartsInTurn);
  assert_eq!((step, action.as_str()), (6, "AssignPart"));
  assert_eq!((wanted.owners[&4], got.owners[&4]), (4, 1));
}

#[test]
fn accept_matrix_without_a_shard_diverges() {
  let (step, action, wanted, got) = divergence("lostShardFailsTheRunTest", Fault::MatrixNotCompared);
  assert_eq!((step, action.as_str()), (4, "JoinShards"));
  assert_eq!(got.plan, Plan::Planned(Split { count: 4, matrix: [1, 2, 3].into() }));
  assert_eq!((wanted.gate, got.gate), (Outcome::Failure, Outcome::Success));
}

#[test]
fn accept_failed_shard_diverges() {
  let (step, action, wanted, got) = divergence("oneBadShardFailsTheRunTest", Fault::ShardResultsIgnored);
  assert_eq!((step, action.as_str()), (3, "JoinShards"));
  assert_eq!(got.ended[&3], Outcome::Failure);
  assert_eq!((wanted.gate, got.gate), (Outcome::Skipped, Outcome::Success));
}

/// Quint strings have no line breaks. A value with one, or with shell syntax, is refused like any
/// other, and the message stays one line, so that it cannot carry a workflow command.
#[test]
fn a_value_with_line_breaks_or_shell_syntax_is_refused_on_one_line() {
  for (job, variable) in JOBS {
    for text in ["4\n8", "4\nx-shard-count=2", "\n4", "4\n", "$(touch ran)", "4;touch ran", "::error::x", "\u{664}"] {
      let ran = run_plan(variable, text);
      assert!(!ran.success, "{job}: {text:?}");
      assert_eq!(ran.outputs, BTreeMap::new(), "{job}: {text:?}");
      let annotations = ran.printed.lines().filter(|line| line.contains("::error::The repository variable"));
      assert_eq!(annotations.count(), 1, "{}", ran.printed);
      assert!(!ran.printed.lines().any(|line| line.starts_with("::error::x")), "{}", ran.printed);
    }
  }
}

/// The condition of the gate job lets it start only after `success`. Its step does not rely on
/// that, nor on outputs that `matrix-plan` always gives.
#[test]
fn the_gate_step_alone_refuses_every_other_input() {
  for (job, _) in JOBS {
    let script = gate_script(job, None);
    for (count, shards) in [("1", "[1]"), ("2", "[1,2]"), ("4", "[1,2,3,4]"), ("8", "[1,2,3,4,5,6,7,8]")] {
      assert!(run_gate(&script, "success", count, shards).success, "{job}: {count}");
    }
    for (result, count, shards) in [
      ("failure", "4", "[1,2,3,4]"),
      ("cancelled", "4", "[1,2,3,4]"),
      ("skipped", "4", "[1,2,3,4]"),
      ("", "4", "[1,2,3,4]"),
      ("success", "", ""),
      ("success", "4", ""),
      ("success", "", "[1,2,3,4]"),
      ("success", "4", "[1,2]"),
      ("success", "2", "[1,2,3,4]"),
      ("success", "3", "[1,2,3]"),
      ("success", "4", "[1,2,2,4]"),
      ("success", "4", "[1,2,3,4,5]"),
    ] {
      let ran = run_gate(&script, result, count, shards);
      assert!(!ran.success, "{job}: {result:?} {count:?} {shards:?}");
      assert_eq!(ran.outputs, BTreeMap::new());
    }
  }
}
