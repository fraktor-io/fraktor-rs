// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! Replays `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt` on the two commands that
//! `ci.yml` runs: `xtask check-workflows --receipt` in each shard of `check-tools`, and
//! `xtask check-workflows --needs` in `check`.
//!
//! The driver gives the commands the environment that GitHub would, and keeps the receipts as the
//! first command wrote them. A negative control hands over something else than the model says, so
//! that a command answers as one without the rule would.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
  process::Command,
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use tools_check_domain::{check_gate_verdict, joined_outcome, GateVerdict, JobOutcome};
use workflow_verify::{tools_names, xtask_cli};
use workflows_domain::{
  contract::{TOOLS_REPLAYS, TOOLS_SPLIT, TOOLS_STEPS},
  LINTS, LINTS_BUILD,
};

const SPEC: &str = "specs/boundary/check_tools_receipts_boundary.qnt";
const MAIN: &str = "check_tools_receipts_boundary";
const SEED: &str = "0x207a";
const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 8] = [
  ("everyShardAnswersTest", 12),
  ("failedStepLeavesNoReceiptTest", 6),
  ("targetLeftOutTest", 8),
  ("targetWithoutShardTest", 5),
  ("stepWithoutShardTest", 5),
  ("unnamedStepTest", 4),
  ("gateDisagreesTest", 5),
  ("skippedJobTest", 4),
];
/// What `check` says about the results of `check-tools`. It names a cancelled matrix first.
const RESULTS: [&str; 2] = [
  "invalid check contract: layout=true gate=true routing=true tests=true lints=true",
  "invalid check-tools gate verdict: ",
];
/// What it says about the receipts.
const RECEIPTS: [&str; 3] =
  ["missing tools receipt of shard ", "check-tools-owners: ", "incorrect producer or failed tools-"];

/// The test target that `LongTarget` stands for. `OtherTargets` stands for every other part.
const LONG_TARGET: &str = "--test matrix_plan_mbt";

/// The first names are those of `TOOLS_STEPS`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Tool {
  Draft,
  Readiness,
  Crates,
  Domains,
  Shards,
  SynTests,
  LongTarget,
  OtherTargets,
}

impl Tool {
  const ALL: [Self; 8] = [
    Self::Draft,
    Self::Readiness,
    Self::Crates,
    Self::Domains,
    Self::Shards,
    Self::SynTests,
    Self::LongTarget,
    Self::OtherTargets,
  ];
  const STEPS: [Self; 6] = [Self::Draft, Self::Readiness, Self::Crates, Self::Domains, Self::Shards, Self::SynTests];

  fn name(self) -> String {
    format!("{self:?}")
  }

  /// What the plan and the receipts call it.
  fn names(self) -> Vec<String> {
    match self {
      | Self::LongTarget => parts().filter(|part| *part == LONG_TARGET).cloned().collect(),
      | Self::OtherTargets => parts().filter(|part| *part != LONG_TARGET).cloned().collect(),
      | step => vec![step.name()],
    }
  }
}

/// The test targets of the step that every shard runs, as the plan names them.
fn parts() -> impl Iterator<Item = &'static String> {
  tools_names().iter().filter(|name| !TOOLS_STEPS.contains(&name.as_str()))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  Success,
  Failure,
  Cancelled,
  Skipped,
}

impl Outcome {
  fn result(self) -> String {
    format!("{self:?}").to_lowercase()
  }

  const fn job(self) -> JobOutcome {
    match self {
      | Self::Success => JobOutcome::Success,
      | Self::Failure => JobOutcome::Failure,
      | Self::Cancelled => JobOutcome::Cancelled,
      | Self::Skipped => JobOutcome::Skipped,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Results {
  required: bool,
  matrix:   Outcome,
  gate:     Outcome,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Verdict {
  Waiting,
  Accepted,
  Refused,
}

/// What the commands leave. The model state also holds what goes into them.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Answer {
  receipts: BTreeMap<u32, BTreeSet<Tool>>,
  verdict:  Verdict,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Answer,
}

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  GateUnread,
  FailedStepUnseen,
  TargetUnseen,
  OwnersUnread,
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

/// `check-workflows` with the identity of one run.
fn check_workflows() -> Command {
  let mut command = xtask_cli();
  command
    .current_dir(ROOT)
    .arg("check-workflows")
    .env("GITHUB_EVENT_NAME", "pull_request")
    .env("GITHUB_RUN_ID", "321")
    .env("GITHUB_RUN_ATTEMPT", "1")
    .env("GITHUB_SHA", "a".repeat(40));
  command
}

/// The receipt of a lane, or the reason why it left none.
fn receipt(lane: &str, owners: &str, steps: &Value) -> std::result::Result<String, String> {
  let files = tempfile::tempdir().unwrap();
  let outputs = files.path().join("outputs");
  fs::write(&outputs, "").unwrap();
  let ran = check_workflows()
    .args(["--receipt", lane])
    .env("CHECK_STEPS", steps.to_string())
    .env("CHECK_TOOLS_OWNERS", owners)
    .env("GITHUB_OUTPUT", &outputs)
    .output()
    .unwrap();
  let written = fs::read_to_string(&outputs).unwrap();
  assert_eq!(ran.status.success(), !written.is_empty(), "{lane}: {written}");
  let text = written.trim().strip_prefix("receipt=").map(str::to_owned);
  text.ok_or_else(|| String::from_utf8(ran.stderr).unwrap())
}

fn outcomes<'a>(steps: impl IntoIterator<Item = (&'a str, &'static str)>) -> Value {
  Value::from_iter(steps.into_iter().map(|(step, outcome)| (step, json!({ "outcome": outcome }))))
}

struct Replay {
  fault:    Option<Fault>,
  count:    u32,
  owners:   BTreeMap<Tool, u32>,
  /// The receipts of `check-lints` and `check-lints-build`. The jobs beside `check-tools` are always good here.
  lints:    [String; 2],
  receipts: BTreeMap<u32, String>,
  verdict:  Verdict,
  log:      Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let lints = [("lints", LINTS), ("lints-build", LINTS_BUILD)]
      .map(|(lane, ids)| receipt(lane, "", &outcomes(ids.iter().map(|id| (*id, "success")))).unwrap());
    let (owners, receipts, log) = (BTreeMap::new(), BTreeMap::new(), Rc::clone(log));
    Self { fault, count: 2, owners, lints, receipts, verdict: Verdict::Waiting, log }
  }

  fn plan(&mut self, count: u32, owners: BTreeMap<Tool, u32>) {
    self.count = count;
    self.owners = owners;
    self.receipts.clear();
    self.verdict = Verdict::Waiting;
  }

  fn tools_receipt(
    shard: u32,
    owners: &BTreeMap<Tool, u32>,
    failed: &BTreeSet<Tool>,
    left: &BTreeSet<Tool>,
  ) -> Option<String> {
    let owned = |tool: Tool| owners.get(&tool) == Some(&shard);
    let targets = [Tool::LongTarget, Tool::OtherTargets].into_iter().filter(|tool| owned(*tool));
    let targets_failed = targets.clone().any(|tool| failed.contains(&tool));
    let names = Tool::STEPS.map(Tool::name);
    let steps = names.iter().zip(Tool::STEPS).map(|(name, tool)| {
      let outcome = match (owned(tool), failed.contains(&tool)) {
        | (true, false) => "success",
        | (true, true) => "failure",
        | (false, _) => "skipped",
      };
      (name.as_str(), outcome)
    });
    let split = if targets_failed { "failure" } else { "success" };
    let mut steps = outcomes(steps.chain([(TOOLS_SPLIT, split), (TOOLS_REPLAYS, "success")]));
    // `xtask tool-replays` writes this output after its tests.
    let ran: Vec<_> = targets.filter(|tool| !left.contains(tool)).flat_map(Tool::names).collect();
    if !targets_failed {
      steps[TOOLS_SPLIT]["outputs"] = json!({ "parts": json!(ran).to_string() });
    }
    match receipt(&format!("tools-{shard}"), &owners_json(owners), &steps) {
      | Ok(receipt) => Some(receipt),
      | Err(reason) => {
        let own = ["missing success for ", "Workflow did not run ", "check-tools-owners: "];
        assert!(own.iter().any(|own| reason.starts_with(own)), "{reason}");
        None
      },
    }
  }

  fn run_shard(&mut self, shard: u32, failed: &BTreeSet<Tool>, left: &BTreeSet<Tool>) {
    let nothing = BTreeSet::new();
    let failed = if self.fault == Some(Fault::FailedStepUnseen) { &nothing } else { failed };
    let left = if self.fault == Some(Fault::TargetUnseen) { &nothing } else { left };
    match Self::tools_receipt(shard, &self.owners, failed, left) {
      | Some(receipt) => self.receipts.insert(shard, receipt),
      | None => self.receipts.remove(&shard),
    };
    self.verdict = Verdict::Waiting;
  }

  /// The plan and the receipts that `check` gets. The fault moves a step that no shard runs to the
  /// last shard, in both.
  fn handed_over(&self) -> (BTreeMap<Tool, u32>, BTreeMap<u32, String>) {
    if self.fault != Some(Fault::OwnersUnread) {
      return (self.owners.clone(), self.receipts.clone());
    }
    let shards = 1..=self.count;
    let owners: BTreeMap<_, _> = Tool::ALL
      .into_iter()
      .map(|tool| (tool, self.owners.get(&tool).copied().filter(|shard| shards.contains(shard)).unwrap_or(self.count)))
      .collect();
    let receipt = |shard: &u32| Self::tools_receipt(*shard, &owners, &BTreeSet::new(), &BTreeSet::new()).unwrap();
    let receipts = self.receipts.keys().map(|shard| (*shard, receipt(shard))).collect();
    (owners, receipts)
  }

  fn judge(&mut self, results: Results) {
    let gate = if self.fault == Some(Fault::GateUnread) { Outcome::Success } else { results.gate };
    let (owners, receipts) = self.handed_over();
    let outputs = receipts.iter().map(|(shard, receipt)| (format!("receipt-{shard}"), json!(receipt)));
    let needs = json!({
      "check-tests-workspace": {"result": "success"},
      "check-loom": {"result": "success"},
      "check-tests": {"result": "success"},
      "check-lints": {"result": "success", "outputs": {"receipt": self.lints[0]}},
      "check-lints-build": {"result": "success", "outputs": {"receipt": self.lints[1]}},
      "check-tools": {"result": results.matrix.result(), "outputs": Value::from_iter(outputs)},
      "check-tools-gate": {"result": gate.result()},
      "matrix-plan": {"outputs": {
        "check-tools-shard-count": self.count.to_string(), "check-tools-owners": owners_json(&owners)
      }},
      "pr-ci-jobs": {"outputs": {"run-check-tools": results.required.to_string()}}
    });
    let files = tempfile::tempdir().unwrap();
    let ran = check_workflows()
      .arg("--needs")
      .env("CHECK_NEEDS", needs.to_string())
      .env("RUNNER_TEMP", files.path())
      .output()
      .unwrap();
    let text = String::from_utf8(ran.stderr).unwrap();
    let names = |reasons: &[&str]| text.lines().any(|line| reasons.iter().any(|reason| line.starts_with(reason)));
    let refused = names(&RESULTS) || names(&RECEIPTS);
    assert_eq!(ran.status.success(), !refused, "{text}");
    // The command refuses the results exactly when the domain does.
    let joined = joined_outcome(results.matrix.job(), gate.job());
    let domain = check_gate_verdict(JobOutcome::Success, JobOutcome::Success, results.required, joined);
    assert_eq!(names(&RESULTS), domain == GateVerdict::Fail, "{text}");
    self.verdict = if refused { Verdict::Refused } else { Verdict::Accepted };
  }

  fn view(&self) -> View {
    let tools = |receipt: &String| {
      let receipt: Value = serde_json::from_str(receipt).unwrap();
      let steps = receipt["steps"].as_array().unwrap();
      assert!([TOOLS_SPLIT, TOOLS_REPLAYS].iter().all(|step| steps.contains(&json!(step))), "{receipt}");
      let listed = |tool: &Tool| {
        let names = tool.names();
        let listed = names.iter().filter(|name| steps.contains(&json!(name))).count();
        assert!(listed == 0 || listed == names.len(), "{tool:?}: {receipt}");
        listed > 0
      };
      Tool::ALL.into_iter().filter(listed).collect()
    };
    let receipts = self.receipts.iter().map(|(shard, receipt)| (*shard, tools(receipt))).collect();
    View { seen: Answer { receipts, verdict: self.verdict } }
  }
}

fn owners_json(owners: &BTreeMap<Tool, u32>) -> String {
  let named = |(tool, shard): (&Tool, &u32)| tool.names().into_iter().map(|name| (name, *shard)).collect::<Vec<_>>();
  Value::from_iter(owners.iter().flat_map(named)).to_string()
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).cloned();
  let value = value.unwrap_or_else(|| panic!("{}: no argument `{name}`", step.action_taken));
  T::deserialize(value).unwrap_or_else(|err| panic!("{}: {name}: {err}", step.action_taken))
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Init" => {
        let first = [Tool::Crates, Tool::LongTarget];
        self.plan(2, Tool::ALL.map(|tool| (tool, if first.contains(&tool) { 1 } else { 2 })).into());
      },
      | "Plan" => self.plan(pick(step, "count"), pick(step, "owners")),
      | "RunShard" => self.run_shard(pick(step, "shard"), &pick(step, "failed"), &pick(step, "left")),
      | "Judge" => self.judge(pick(step, "results")),
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.view()));
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (Result<()>, Vec<(String, View)>) {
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
      max_samples: Some(2),
      max_steps: Some(14),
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

/// The step at which the replay of `run` stops under `fault`, with the answers of the model and of
/// the command.
fn divergence(run: &str, fault: Fault) -> (usize, String, Answer, Answer) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err:#}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command without the rule must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} on {run}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1.seen.clone(), log[step].1.seen.clone())
}

#[test]
fn replays_every_run_and_random_walks() {
  assert!(Path::new(ROOT).join(".github/workflows/ci.yml").is_file());
  assert_eq!(Tool::STEPS.map(Tool::name), TOOLS_STEPS);
  assert!(parts().any(|part| part == LONG_TARGET), "the plan has no {LONG_TARGET}");
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), 2 * 15);
  for verdict in [Verdict::Accepted, Verdict::Refused] {
    assert!(log.iter().any(|(_, view)| view.seen.verdict == verdict), "the walks never reach {verdict:?}");
  }
}

#[test]
fn accept_matrix_without_its_gate_diverges() {
  let (step, action, wanted, got) = divergence("gateDisagreesTest", Fault::GateUnread);
  assert_eq!((step, action.as_str()), (3, "Judge"));
  assert_eq!((wanted.verdict, got.verdict), (Verdict::Refused, Verdict::Accepted));
}

#[test]
fn accept_receipt_with_a_failed_step_diverges() {
  let (step, action, wanted, got) = divergence("failedStepLeavesNoReceiptTest", Fault::FailedStepUnseen);
  assert_eq!((step, action.as_str()), (2, "RunShard"));
  assert!(!wanted.receipts.contains_key(&2) && got.receipts[&2].contains(&Tool::SynTests), "{got:?}");
}

#[test]
fn accept_receipt_without_a_test_target_diverges() {
  let (step, action, wanted, got) = divergence("targetLeftOutTest", Fault::TargetUnseen);
  assert_eq!((step, action.as_str()), (2, "RunShard"));
  assert!(!wanted.receipts.contains_key(&2) && got.receipts[&2].contains(&Tool::OtherTargets), "{got:?}");
}

#[test]
fn accept_step_without_a_shard_diverges() {
  let (step, action, wanted, got) = divergence("stepWithoutShardTest", Fault::OwnersUnread);
  assert_eq!((step, action.as_str()), (4, "Judge"));
  assert_eq!((wanted.verdict, got.verdict), (Verdict::Refused, Verdict::Accepted));
}
