// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! Replays `tools/xtask/specs/boundary/merge_group_shards_boundary.qnt` on the steps of `ci.yml`
//! and `main-pr-ci.yml` that the model names.
//!
//! The driver runs the scripts of `pr-ci-jobs`, `merge-group-tests-gate` and Fraktor CI Gate with
//! bash, and hands each one the outputs of the one before it. What GitHub does between them is
//! played here: the result of a matrix, and the `if` of the gate job, whose text
//! `xtask check-workflows` fixes. A negative control takes one rule out of the scripts.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  process::Command,
  rc::Rc,
};

use check_domain::merge_group_split::{Shard, ShardCount};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

#[path = "merge_group_gate/step_script.rs"]
mod step_script;
use step_script::extract_gate_script;

const SPEC: &str = "specs/boundary/merge_group_shards_boundary.qnt";
const MAIN: &str = "merge_group_shards_boundary";
const SEED: &str = "0x2177";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 5] = [
  ("fourShardsByDefaultTest", 5),
  ("everyAllowedNumberTest", 17),
  ("otherValuesAreRefusedTest", 20),
  ("oneBadShardFailsTheGroupTest", 21),
  ("lostShardFailsTheGroupTest", 16),
];

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  Unset,
  Digits(i64),
  Text(String),
}

impl Setting {
  /// What `${{ vars.MERGE_GROUP_TEST_SHARDS }}` gives the step.
  fn text(&self) -> String {
    match self {
      | Self::Unset => String::new(),
      | Self::Digits(number) => number.to_string(),
      | Self::Text(text) => text.clone(),
    }
  }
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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Verdict {
  Undecided,
  Passed,
  Failed,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Group {
  setting: Setting,
  plan:    Plan,
  ended:   BTreeMap<u32, Outcome>,
  gate:    Outcome,
  verdict: Verdict,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  group: Group,
}

/// A rule that the workflow under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  AnyNumberAccepted,
  MatrixNotCompared,
  ShardResultsIgnored,
  TestsNotRequired,
}

/// The three scripts, with the text that makes each rule.
struct Scripts {
  plan:  String,
  join:  String,
  judge: String,
}

impl Scripts {
  fn of(fault: Option<Fault>) -> Self {
    let plan = extract_gate_script("ci.yml", "Plan the merge group test shards");
    let join = extract_gate_script("ci.yml", "Require every merge group test shard");
    let judge = extract_gate_script("main-pr-ci.yml", "Require CI success");
    let without = |script: &str, rule: &str, other: &str| {
      assert_eq!(script.matches(rule).count(), 1, "the script has the rule `{rule}` once");
      script.replace(rule, other)
    };
    match fault {
      | Some(Fault::AnyNumberAccepted) => Self { plan: without(&plan, "2|4|8|16) ;;", "[0-9]*) ;;"), join, judge },
      | Some(Fault::MatrixNotCompared) => {
        Self { join: without(&join, " || \"$SHARDS_JSON\" != \"$shards\"", ""), plan, judge }
      },
      | Some(Fault::ShardResultsIgnored) => {
        Self { join: without(&join, " || \"$TESTS_RESULT\" != success", ""), plan, judge }
      },
      | Some(Fault::TestsNotRequired) => {
        Self { judge: without(&judge, " || \"$MERGE_GROUP_TESTS_RESULT\" != success", ""), plan, join }
      },
      | None => Self { plan, join, judge },
    }
  }
}

/// How a step ended, what it printed, and the outputs that it left.
struct Ran {
  success: bool,
  printed: String,
  outputs: BTreeMap<String, String>,
}

/// Runs a script as `shell: bash` does.
fn run_step(script: &str, envs: &[(&str, &str)]) -> Ran {
  let files = tempfile::tempdir().unwrap();
  let outputs = files.path().join("outputs");
  fs::write(&outputs, "").unwrap();
  let ran = Command::new("bash")
    .args(["--noprofile", "--norc", "-eo", "pipefail", "-c", script])
    .current_dir(files.path())
    .env("GITHUB_OUTPUT", &outputs)
    .env("GITHUB_STEP_SUMMARY", "")
    .envs(envs.iter().copied())
    .output()
    .unwrap();
  let left = fs::read_to_string(outputs).unwrap();
  let pair = |line: &str| line.split_once('=').map(|(name, value)| (name.to_owned(), value.to_owned()));
  Ran {
    success: ran.status.success(),
    printed: String::from_utf8([ran.stdout, ran.stderr].concat()).unwrap(),
    outputs: left.lines().map(|line| pair(line).unwrap_or_else(|| panic!("no output: {line}"))).collect(),
  }
}

type Log = Rc<RefCell<Vec<(String, Group)>>>;

struct Replay {
  fault:   Option<Fault>,
  scripts: Scripts,
  /// The outputs of `pr-ci-jobs`.
  planned: BTreeMap<String, String>,
  /// The output `result` of `merge-group-tests-gate`.
  joined:  String,
  group:   Group,
  log:     Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    Self {
      fault,
      scripts: Scripts::of(fault),
      planned: BTreeMap::new(),
      joined: String::new(),
      group: Self::group(Setting::Unset, Plan::Unplanned),
      log: Rc::clone(log),
    }
  }

  fn group(setting: Setting, plan: Plan) -> Group {
    let ended = (1..=16).map(|shard| (shard, Outcome::Waiting)).collect();
    Group { setting, plan, ended, gate: Outcome::Waiting, verdict: Verdict::Undecided }
  }

  fn matrix(&self) -> BTreeSet<u32> {
    match &self.group.plan {
      | Plan::Planned(split) => split.matrix.clone(),
      | Plan::Refused | Plan::Unplanned => BTreeSet::new(),
    }
  }

  fn read_variable(&mut self, setting: Setting) {
    let text = setting.text();
    let ran = run_step(&self.scripts.plan, &[("MERGE_GROUP_TEST_SHARDS", &text)]);
    let plan = if ran.success {
      let count = ran.outputs["merge-group-shard-count"].parse().unwrap();
      let matrix: Vec<u32> = serde_json::from_str(&ran.outputs["merge-group-shards-json"]).unwrap();
      if self.fault.is_none() {
        let known = ShardCount::of(count).unwrap_or_else(|| panic!("xtask refuses {count} shards"));
        assert!(matrix.iter().all(|shard| Shard::of(*shard, known).is_some()), "{matrix:?} of {count}");
      }
      Plan::Planned(Split { count, matrix: matrix.into_iter().collect() })
    } else {
      assert_eq!(ran.outputs, BTreeMap::new(), "a refused value leaves no output");
      assert!(
        ran.printed.starts_with("::error::The repository variable MERGE_GROUP_TEST_SHARDS is "),
        "{}",
        ran.printed
      );
      Plan::Refused
    };
    self.planned = ran.outputs;
    self.joined.clear();
    self.group = Self::group(setting, plan);
  }

  fn lose_shard(&mut self, lost: u32) {
    let Plan::Planned(split) = &mut self.group.plan else { panic!("no matrix") };
    assert!(split.matrix.remove(&lost));
    let left = serde_json::to_string(&split.matrix).unwrap();
    self.planned.insert("merge-group-shards-json".to_owned(), left);
  }

  fn run_shards(&mut self, bad: u32, outcome: Outcome) {
    for shard in self.matrix() {
      self.group.ended.insert(shard, if shard == bad { outcome } else { Outcome::Success });
    }
  }

  /// `needs.merge-group-tests.result`. Without a plan the condition of the job skips it.
  fn matrix_result(&self) -> &'static str {
    let outcomes: Vec<_> = self.matrix().iter().map(|shard| self.group.ended[shard]).collect();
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
    self.group.gate = if !starts {
      Outcome::Skipped
    } else {
      let output = |name: &str| self.planned.get(name).cloned().unwrap_or_default();
      let (count, shards) = (output("merge-group-shard-count"), output("merge-group-shards-json"));
      let ran =
        run_step(&self.scripts.join, &[("TESTS_RESULT", result), ("SHARD_COUNT", &count), ("SHARDS_JSON", &shards)]);
      self.joined = ran.outputs.get("result").cloned().unwrap_or_default();
      assert_eq!(ran.success, self.joined == "success", "{}", ran.printed);
      if ran.success {
        Outcome::Success
      } else {
        Outcome::Failure
      }
    };
  }

  /// The other jobs all succeeded, and the result of the whole workflow says so too, so that the
  /// result of the shards has to count by itself.
  fn judge(&mut self) {
    let ran = run_step(&self.scripts.judge, &[
      ("EVENT", "merge_group"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("DOCS_ONLY", "false"),
      ("CI_RESULT", "success"),
      ("FAST_GATES_RESULT", "success"),
      ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
      ("MERGE_GROUP_TESTS_RESULT", &self.joined),
    ]);
    self.group.verdict = if ran.success { Verdict::Passed } else { Verdict::Failed };
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).cloned();
  let value = value.unwrap_or_else(|| panic!("{}: no argument `{name}`", step.action_taken));
  T::deserialize(value).unwrap_or_else(|err| panic!("{}: {name}: {err}", step.action_taken))
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self { group: driver.group.clone() })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Init" => self.group = Self::group(Setting::Unset, Plan::Unplanned),
      | "ReadVariable" => self.read_variable(pick(step, "setting")),
      | "LoseShard" => self.lose_shard(pick(step, "shard")),
      | "RunShards" => self.run_shards(pick(step, "shard"), pick(step, "outcome")),
      | "JoinShards" => self.join_shards(),
      | "Judge" => self.judge(),
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.group.clone()));
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (Result<()>, Vec<(String, Group)>) {
  let log = Log::default();
  let driver = Replay::new(fault, &log);
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(16),
      max_steps: Some(20),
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

/// The step at which the replay of `run` stops under `fault`, with the merge group of the model and
/// that of the workflow.
fn divergence(run: &str, fault: Fault) -> (usize, String, Group, Group) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err:#}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a workflow without the rule must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} on {run}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1.clone(), log[step].1.clone())
}

#[test]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), 16 * 21);
  for verdict in [Verdict::Passed, Verdict::Failed] {
    assert!(log.iter().any(|(_, group)| group.verdict == verdict), "the walks never reach {verdict:?}");
  }
  for gate in [Outcome::Success, Outcome::Failure, Outcome::Skipped] {
    assert!(log.iter().any(|(_, group)| group.gate == gate), "the gate job never ends as {gate:?}");
  }
}

#[test]
fn accept_any_number_diverges() {
  let (step, action, wanted, got) = divergence("otherValuesAreRefusedTest", Fault::AnyNumberAccepted);
  assert_eq!((step, action.as_str()), (1, "ReadVariable"));
  assert_eq!(wanted.plan, Plan::Refused);
  assert_eq!(got.plan, Plan::Planned(Split { count: 3, matrix: [1, 2, 3].into() }));
}

#[test]
fn accept_matrix_without_a_shard_diverges() {
  let (step, action, wanted, got) = divergence("lostShardFailsTheGroupTest", Fault::MatrixNotCompared);
  assert_eq!((step, action.as_str()), (4, "JoinShards"));
  assert_eq!(got.plan, Plan::Planned(Split { count: 4, matrix: [1, 2, 3].into() }));
  assert_eq!((wanted.gate, got.gate), (Outcome::Failure, Outcome::Success));
}

#[test]
fn accept_failed_shard_diverges() {
  let (step, action, wanted, got) = divergence("oneBadShardFailsTheGroupTest", Fault::ShardResultsIgnored);
  assert_eq!((step, action.as_str()), (3, "JoinShards"));
  assert_eq!(got.ended[&3], Outcome::Failure);
  assert_eq!((wanted.gate, got.gate), (Outcome::Skipped, Outcome::Success));
}

#[test]
fn accept_group_without_test_result_diverges() {
  let (step, action, wanted, got) = divergence("oneBadShardFailsTheGroupTest", Fault::TestsNotRequired);
  assert_eq!((step, action.as_str()), (4, "Judge"));
  assert_eq!((wanted.gate, got.gate), (Outcome::Skipped, Outcome::Skipped));
  assert_eq!((wanted.verdict, got.verdict), (Verdict::Failed, Verdict::Passed));
}

/// Quint strings have no line breaks. A value with one, or with shell syntax, is refused like any
/// other, and the message stays one line, so that it cannot carry a workflow command.
#[test]
fn a_value_with_line_breaks_or_shell_syntax_is_refused_on_one_line() {
  let scripts = Scripts::of(None);
  for text in
    ["4\n8", "4\nmerge-group-shard-count=2", "\n4", "4\n", "$(touch ran)", "4;touch ran", "::error::x", "\u{664}"]
  {
    let ran = run_step(&scripts.plan, &[("MERGE_GROUP_TEST_SHARDS", text)]);
    assert!(!ran.success, "{text:?}");
    assert_eq!(ran.outputs, BTreeMap::new(), "{text:?}");
    assert_eq!(ran.printed.lines().count(), 1, "{}", ran.printed);
  }
}

/// The condition of the gate job lets it start only after `success`. Its step does not rely on
/// that, nor on outputs that `pr-ci-jobs` always gives.
#[test]
fn the_gate_step_alone_refuses_every_other_input() {
  let scripts = Scripts::of(None);
  let run = |result, count, shards| {
    run_step(&scripts.join, &[("TESTS_RESULT", result), ("SHARD_COUNT", count), ("SHARDS_JSON", shards)])
  };
  assert!(run("success", "4", "[1,2,3,4]").success);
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
  ] {
    let ran = run(result, count, shards);
    assert!(!ran.success, "{result:?} {count:?} {shards:?}");
    assert_eq!(ran.outputs, BTreeMap::new());
  }
}
