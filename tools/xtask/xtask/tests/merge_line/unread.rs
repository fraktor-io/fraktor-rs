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

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  outcome: Outcome,
}

#[derive(Clone, Debug, Default)]
struct Input {
  stage:      u64,
  incomplete: BTreeSet<u64>,
  queued:     BTreeSet<u64>,
  shared:     bool,
}

type Observed = Rc<RefCell<Vec<Outcome>>>;

struct Replay {
  rule:     Rule,
  input:    Input,
  /// Taken from the CLI when the pass starts and shown step by step as the model reaches it.
  result:   Outcome,
  outcome:  Outcome,
  observed: Observed,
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
    Ok(Self { outcome: driver.outcome.clone() })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &[], nondet: &["event"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).unwrap().clone();
    match step.action_taken.as_str() {
      | "Idle" => {},
      | "Started" => {
        self.input = Input {
          stage:      u64::deserialize(pick("stage"))?,
          incomplete: BTreeSet::deserialize(pick("incomplete"))?,
          queued:     BTreeSet::deserialize(pick("queued"))?,
          shared:     bool::deserialize(pick("shared"))?,
        };
        self.result = result(self.rule, &self.input);
        self.outcome = Outcome::default();
      },
      | "PullRead" => {},
      | "PullConsidered" => {
        let pull = u64::deserialize(pick("pull"))?;
        if self.result.armed.contains(&pull) {
          self.outcome.armed.insert(pull);
        }
      },
      | "Finished" => {
        self.outcome = self.result.clone();
        self.observed.borrow_mut().push(self.outcome.clone());
      },
      | other => panic!("unexpected merge-line unread event {other}"),
    }
    Ok(())
  }
}

fn replay(rule: Rule, test: &str) -> (Result<()>, Vec<Outcome>) {
  let observed = Observed::default();
  let driver = Replay {
    rule,
    input: Input::default(),
    result: Outcome::default(),
    outcome: Outcome::default(),
    observed: Rc::clone(&observed),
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
  (result, outcomes)
}

fn outcome(armed: &[u64], left_out: &[u64], stopped: bool) -> Outcome {
  Outcome { armed: armed.iter().copied().collect(), left_out: left_out.iter().copied().collect(), stopped }
}

#[test]
fn merge_line_arms_the_others_when_one_pull_request_is_unread() {
  let (result, outcomes) = replay(Rule::Cli, "othersMoveTest");
  result.unwrap();
  assert_eq!(outcomes, [
    outcome(&[2, 3], &[1], false),
    outcome(&[1, 3], &[2], false),
    outcome(&[], &[1, 2, 3], false),
    outcome(&[3], &[2], false),
    outcome(&[1, 2, 3], &[], false),
  ]);

  let (result, outcomes) = replay(Rule::Cli, "stageOneTest");
  result.unwrap();
  assert_eq!(outcomes, [
    outcome(&[1], &[], false),
    outcome(&[], &[], false),
    outcome(&[], &[], true),
    outcome(&[], &[], true),
  ]);

  let (result, outcomes) = replay(Rule::Cli, "sharedFailureTest");
  result.unwrap();
  assert_eq!(outcomes, [outcome(&[], &[], true), outcome(&[], &[], true)]);
}

#[test]
fn stopping_the_pass_keeps_the_others_waiting() {
  let (result, outcomes) = replay(Rule::StopThePass, "othersMoveTest");
  let error = result.expect_err("the first pass must detect that #2 and #3 were not armed");
  assert!(error.to_string().contains("State invariant failed"), "outcome.armed must diverge: {error:#}");
  assert_eq!(outcomes, [], "first divergence must be PullConsidered of #2 (outcome.armed)");
}

#[test]
fn leaving_a_pull_request_out_in_stage_one_breaks_the_order() {
  let (result, outcomes) = replay(Rule::LeaveOutInStageOne, "stageOneTest");
  let error = result.expect_err("the third pass must detect that #2 was armed although #1 is unread");
  assert!(error.to_string().contains("State invariant failed"), "outcome.stopped must diverge: {error:#}");
  assert_eq!(outcomes.len(), 3, "first divergence must be Finished of the third pass");
  assert_eq!(outcomes[2], outcome(&[2], &[1], false), "the third pass armed #2 past the unread #1");
}
