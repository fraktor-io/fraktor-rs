// SPDX-License-Identifier: Apache-2.0
//! Replay #2289 through the Merge Line CLI in `act` mode: which pull requests does it arm when
//! GitHub gives an incomplete answer for some of them?
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  process::Command,
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{both_gates, head_sha, pr_node, wakeup::workspace, xtask_bin, MockEnv, REPO};

const PULLS: [u64; 3] = [1, 2, 3];

#[derive(Clone, Copy, PartialEq)]
enum Rule {
  Cli,
  /// The rule before #2289: one incomplete answer stops the pass.
  StopThePass,
  /// Leaves the unread pull request out in stage 1 as well, which breaks the order.
  LeaveOutInStageOne,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Outcome {
  armed:    BTreeSet<u64>,
  left_out: BTreeSet<u64>,
  stopped:  bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ActionStep {
  index:  usize,
  action: String,
  pull:   Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Comparison {
  step:     ActionStep,
  expected: Outcome,
  actual:   Outcome,
}

type Comparisons = Rc<RefCell<Vec<Comparison>>>;

#[derive(Clone, Debug, Deserialize)]
struct View {
  outcome:     Outcome,
  #[serde(skip)]
  step:        Option<ActionStep>,
  #[serde(skip)]
  comparisons: Option<Comparisons>,
}

impl PartialEq for View {
  fn eq(&self, other: &Self) -> bool {
    if let (Some(step), Some(comparisons)) = (&other.step, &other.comparisons) {
      comparisons.borrow_mut().push(Comparison {
        step:     step.clone(),
        expected: self.outcome.clone(),
        actual:   other.outcome.clone(),
      });
    } else if let (Some(step), Some(comparisons)) = (&self.step, &self.comparisons) {
      comparisons.borrow_mut().push(Comparison {
        step:     step.clone(),
        expected: other.outcome.clone(),
        actual:   self.outcome.clone(),
      });
    }
    self.outcome == other.outcome
  }
}

impl Eq for View {}

#[derive(Clone, Debug, Default)]
struct Input {
  stage:      u64,
  incomplete: BTreeSet<u64>,
  queued:     BTreeSet<u64>,
  shared:     bool,
}

type Observed = Rc<RefCell<Vec<Outcome>>>;

struct Replay {
  rule:        Rule,
  input:       Input,
  /// Taken from the CLI when the pass starts and shown step by step as the model reaches it.
  result:      Outcome,
  outcome:     Outcome,
  step_index:  usize,
  last_step:   Option<ActionStep>,
  observed:    Observed,
  comparisons: Comparisons,
}

/// The incomplete answers seen in production, one for each place in the line.
fn break_answer(n: u64, pr: &mut Value) {
  let commit = &mut pr["commits"]["nodes"][0]["commit"];
  match n {
    | 1 => commit["statusCheckRollup"] = Value::Null,
    | 2 => commit["statusCheckRollup"]["contexts"]["pageInfo"] = Value::Null,
    | _ => pr["queueRemovals"] = Value::Null,
  }
}

fn mock(input: &Input) -> MockEnv {
  let mut env = MockEnv::new();
  let mut listed = Vec::new();
  let mut details = BTreeMap::new();
  for n in PULLS {
    let queued = input.queued.contains(&n);
    let mut pr = pr_node(n, both_gates(), &[], &[], None);
    pr["isInMergeQueue"] = json!(queued);
    if input.incomplete.contains(&n) {
      break_answer(n, &mut pr);
    }
    details.insert(format!("p{n}"), pr);
    listed.push(json!({
      "number": n, "headRefOid": head_sha(n), "isDraft": false, "isCrossRepository": false, "isInMergeQueue": queued
    }));
    env.route_raw(&format!("arm_{n}"), &format!("-f id=PR_{n} -f head={}", head_sha(n)), "{}");
    env.route_raw(&format!("files_{n}"), &format!("pulls/{n}/files"), "");
    env.route_raw(&format!("head_{n}"), &format!("pulls/{n} --jq"), &head_sha(n));
  }
  let page = json!({ "pageInfo": { "hasNextPage": false, "endCursor": Value::Null }, "nodes": listed });
  env.route_json(
    "list",
    "pullRequests(states:OPEN",
    &json!({ "data": { "repository": { "pullRequests": page } } }),
  );
  env.route_json("details", "p1:pullRequest", &json!({ "data": { "repository": details } }));
  let classic = if input.shared { json!(["CI Gate", "Lean Gate"]) } else { json!([]) };
  env.route_json("rules", "rules/branches/main", &json!([[]]));
  env.route_json("classic", "repos/o/r/branches/main", &classic);
  env.route_json("main", "repos/o/r/commits/main", &json!({ "sha": head_sha(99) }));
  env.route_json("compare", "repos/o/r/compare/", &json!({ "behind_by": 0 }));
  env
}

/// Runs the real command. An arm counts only when the mutation reached `gh`.
fn run_pass(input: &Input) -> Outcome {
  let env = mock(input);
  env.write_routes();
  let out = Command::new(xtask_bin())
    .args(["merge-line", "--repo", REPO, "--mode", "act", "--stage", &input.stage.to_string()])
    .args(["--now", "2026-12-15T16:30:00Z", "--json"])
    .env("PATH", env.dir.path())
    .env("GH_MOCK_DIR", env.dir.path())
    .env_remove("GITHUB_STEP_SUMMARY")
    .output()
    .unwrap();
  let stderr = String::from_utf8_lossy(&out.stderr);
  let named = |n: &u64| stderr.contains(&format!("#{n} left out, could not be read"));
  let armed = PULLS.into_iter().filter(|n| env.dir.path().join(format!("count_arm_{n}")).exists()).collect();
  let left_out: BTreeSet<u64> = PULLS.into_iter().filter(named).collect();
  let stopped = out.stdout.is_empty();
  assert_eq!(out.status.success(), !stopped && left_out.is_empty(), "every unread PR must fail the run: {stderr}");
  Outcome { armed, left_out, stopped }
}

fn result(rule: Rule, input: &Input) -> Outcome {
  let stopped = Outcome { stopped: true, ..Outcome::default() };
  match rule {
    | Rule::StopThePass if !input.incomplete.is_empty() => stopped,
    | Rule::LeaveOutInStageOne if input.stage == 1 && !input.incomplete.is_empty() && input.queued.is_empty() => {
      let first = PULLS.into_iter().find(|n| !input.incomplete.contains(n));
      Outcome { armed: first.into_iter().collect(), left_out: input.incomplete.clone(), stopped: false }
    },
    | _ => run_pass(input),
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self {
      outcome:     driver.outcome.clone(),
      step:        driver.last_step.clone(),
      comparisons: Some(Rc::clone(&driver.comparisons)),
    })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &[], nondet: &["event"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).unwrap().clone();
    let pull = match step.action_taken.as_str() {
      | "Idle" => None,
      | "Started" => {
        self.input = Input {
          stage:      u64::deserialize(pick("stage"))?,
          incomplete: BTreeSet::deserialize(pick("incomplete"))?,
          queued:     BTreeSet::deserialize(pick("queued"))?,
          shared:     bool::deserialize(pick("shared"))?,
        };
        self.result = result(self.rule, &self.input);
        self.outcome = Outcome::default();
        None
      },
      | "PullRead" => Some(u64::deserialize(pick("pull"))?),
      | "PullConsidered" => {
        let pull = u64::deserialize(pick("pull"))?;
        if self.result.armed.contains(&pull) {
          self.outcome.armed.insert(pull);
        }
        Some(pull)
      },
      | "Finished" => {
        self.outcome = self.result.clone();
        self.observed.borrow_mut().push(self.outcome.clone());
        None
      },
      | other => panic!("unexpected merge-line unread event {other}"),
    };
    self.last_step = Some(ActionStep { index: self.step_index, action: step.action_taken.clone(), pull });
    self.step_index += 1;
    Ok(())
  }
}

fn replay(rule: Rule, test: &str) -> (Result<()>, Vec<Outcome>, Vec<Comparison>) {
  let observed = Observed::default();
  let comparisons = Comparisons::default();
  let driver = Replay {
    rule,
    input: Input::default(),
    result: Outcome::default(),
    outcome: Outcome::default(),
    step_index: 0,
    last_step: None,
    observed: Rc::clone(&observed),
    comparisons: Rc::clone(&comparisons),
  };
  let result = run_test(driver, Config {
    test_name:  format!("merge-line unread {test}"),
    gen_config: TestConfig {
      spec:        workspace().join("specs/merge_line_unread.qnt").to_str().unwrap().to_owned(),
      main:        None,
      test:        test.into(),
      max_samples: Some(1),
      seed:        "0x2289".into(),
    },
  });
  let outcomes = observed.borrow().clone();
  let recorded = comparisons.borrow().clone();
  (result, outcomes, recorded)
}

fn outcome(armed: &[u64], left_out: &[u64], stopped: bool) -> Outcome {
  Outcome { armed: armed.iter().copied().collect(), left_out: left_out.iter().copied().collect(), stopped }
}

fn assert_first_divergence(
  result: Result<()>,
  comparisons: &[Comparison],
  expected_step: ActionStep,
  expected_model: Outcome,
  expected_actual: Outcome,
) {
  let error = result.expect_err("mutant must diverge from the model");
  assert!(
    error.to_string().contains("State invariant failed"),
    "expected State invariant failed at {expected_step:?}: {error:#}"
  );
  let first = comparisons.last().expect("at least one state comparison must be recorded");
  assert!(
    comparisons[..comparisons.len() - 1].iter().all(|c| c.expected == c.actual),
    "earlier comparison already diverged before {expected_step:?}: {comparisons:?}"
  );
  assert_eq!(first.step, expected_step, "first diverging action mismatch");
  assert_eq!(first.expected, expected_model, "expected model outcome mismatch at {expected_step:?}");
  assert_eq!(first.actual, expected_actual, "actual driver outcome mismatch at {expected_step:?}");
}

#[test]
fn merge_line_arms_the_others_when_one_pull_request_is_unread() {
  let (result, outcomes, _) = replay(Rule::Cli, "othersMoveTest");
  result.unwrap();
  assert_eq!(outcomes, [
    outcome(&[2, 3], &[1], false),
    outcome(&[1, 3], &[2], false),
    outcome(&[], &[1, 2, 3], false),
    outcome(&[3], &[2], false),
    outcome(&[1, 2, 3], &[], false),
  ]);

  let (result, outcomes, _) = replay(Rule::Cli, "stageOneTest");
  result.unwrap();
  assert_eq!(outcomes, [
    outcome(&[1], &[], false),
    outcome(&[], &[], false),
    outcome(&[], &[], true),
    outcome(&[], &[], true),
  ]);

  let (result, outcomes, _) = replay(Rule::Cli, "sharedFailureTest");
  result.unwrap();
  assert_eq!(outcomes, [outcome(&[], &[], true), outcome(&[], &[], true)]);
}

#[test]
fn stopping_the_pass_keeps_the_others_waiting() {
  let (result, outcomes, comparisons) = replay(Rule::StopThePass, "othersMoveTest");
  assert_first_divergence(
    result,
    &comparisons,
    ActionStep { index: 7, action: "PullConsidered".into(), pull: Some(2) },
    outcome(&[2], &[], false),
    outcome(&[], &[], false),
  );
  assert_eq!(outcomes, [], "first divergence must happen before the first Finished event");
}

#[test]
fn leaving_a_pull_request_out_in_stage_one_breaks_the_order() {
  let (result, outcomes, comparisons) = replay(Rule::LeaveOutInStageOne, "stageOneTest");
  assert_first_divergence(
    result,
    &comparisons,
    ActionStep { index: 20, action: "Finished".into(), pull: None },
    outcome(&[], &[], true),
    outcome(&[2], &[1], false),
  );
  assert_eq!(outcomes.len(), 3, "first divergence must be Finished of the third pass");
  assert_eq!(outcomes[2], outcome(&[2], &[1], false), "the third pass armed #2 past the unread #1");
}

#[test]
fn cli_emits_report_and_unread_note_when_apply_fails() {
  let input = Input { stage: 2, incomplete: BTreeSet::from([2]), queued: BTreeSet::new(), shared: true };
  let mut env = mock(&input);
  // Make PR #1 fail head revalidation during `apply` while PR #2 is unread.
  env.route_raw("head_1", "pulls/1 --jq", &head_sha(99));
  env.write_routes();
  let out = Command::new(xtask_bin())
    .args(["merge-line", "--repo", REPO, "--mode", "act", "--stage", "2"])
    .args(["--now", "2026-12-15T16:30:00Z", "--json"])
    .env("PATH", env.dir.path())
    .env("GH_MOCK_DIR", env.dir.path())
    .env_remove("GITHUB_STEP_SUMMARY")
    .output()
    .unwrap();
  assert!(!out.status.success(), "CLI must exit non-zero when apply and read both have errors");
  let report: Value = serde_json::from_slice(&out.stdout).expect("CLI must still emit JSON report");
  let waits = report["waits"].as_array().expect("report.waits array");
  assert!(
    waits.iter().any(|w| w.as_str().is_some_and(|s| s.contains("#2 left out, could not be read"))),
    "report waits must include PR #2 unread diagnostic: {report}"
  );
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(stderr.contains("#2 left out, could not be read"), "stderr must include unread diagnostic: {stderr}");
  assert!(
    stderr.contains("arm #1") && stderr.contains("head changed before write"),
    "stderr must include apply failure: {stderr}"
  );
  assert!(!env.dir.path().join("count_arm_1").exists(), "stale PR #1 must not be armed");
  assert!(!env.dir.path().join("count_arm_2").exists(), "unread PR #2 must not be armed");
}
