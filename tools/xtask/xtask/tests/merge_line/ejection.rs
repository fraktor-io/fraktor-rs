// SPDX-License-Identifier: Apache-2.0
//! Replay #2331 through the Merge Line CLI with the evidence GitHub gives for each event.
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
  head_sha,
  wakeup::{arm_head, pull_with_status, read_line, workspace},
};

const PAGE: usize = 2;

#[derive(Clone, Copy, PartialEq)]
enum Rule {
  Cli,
  /// The rule before #2331: the last head entry listed before the removal is the removed head.
  ListPosition,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  head: u64,
  arms: bool,
}

type Observed = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  rule:      Rule,
  view:      View,
  committed: BTreeMap<u64, u64>,
  suites:    BTreeMap<u64, Vec<u64>>,
  pushes:    Vec<(u64, u64)>,
  removals:  Vec<(u64, &'static str)>,
  observed:  Observed,
}

fn timestamp(tick: u64) -> String {
  format!("2026-12-15T00:40:{tick:02}Z")
}

impl Replay {
  fn new(rule: Rule, observed: Observed) -> Self {
    Self {
      rule,
      view: View { head: 1, arms: true },
      committed: BTreeMap::from([(1, 0)]),
      suites: BTreeMap::from([(1, vec![0])]),
      pushes: vec![(0, 1)],
      removals: Vec::new(),
      observed,
    }
  }

  fn snapshot(&self) -> Value {
    let head = self.view.head;
    let mut pr = pull_with_status(true, &[]);
    pr["headRefOid"] = json!(head_sha(head));
    let suites: Vec<_> = self.suites[&head].iter().rev().map(|&at| json!({ "createdAt": timestamp(at) })).collect();
    let commit = &mut pr["commits"]["nodes"][0]["commit"];
    commit["oid"] = json!(head_sha(head));
    commit["checkSuites"] = json!({ "totalCount": suites.len(), "nodes": suites });
    let hidden = self.removals.len().saturating_sub(PAGE);
    let page: Vec<_> = self.removals[hidden..]
      .iter()
      .map(|&(at, reason)| json!({ "createdAt": timestamp(at), "reason": reason }))
      .collect();
    pr["queueRemovals"] = json!({ "pageInfo": { "hasPreviousPage": hidden > 0 }, "nodes": page });
    pr
  }

  fn arms(&self) -> bool {
    let head = self.view.head;
    match self.rule {
      | Rule::Cli => {
        let report = read_line(self.snapshot());
        let armed = arm_head(&report);
        assert!(armed.is_none() || armed == Some(head_sha(head).as_str()), "armed another head: {report}");
        armed.is_some()
      },
      | Rule::ListPosition => {
        let Some(&(removed_at, _)) = self.removals.iter().rfind(|(_, reason)| *reason != "manual") else { return true };
        let listed = self.pushes.iter().copied().chain([(self.committed[&head], head)]);
        listed.filter(|&(at, _)| at <= removed_at).max_by_key(|&(at, _)| at).map(|(_, commit)| commit) != Some(head)
      },
    }
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["world"], nondet: &["event"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| u64::deserialize(step.nondet_picks.get(name).unwrap().clone());
    match step.action_taken.as_str() {
      | "Start" => *self = Self::new(self.rule, Rc::clone(&self.observed)),
      | "Committed" => drop(self.committed.insert(pick("commit")?, pick("at")?)),
      | "Pushed" => {
        let (commit, at) = (pick("commit")?, pick("at")?);
        self.view.head = commit;
        self.pushes.push((at, commit));
        self.suites.entry(commit).or_insert_with(|| vec![at]);
      },
      | "Rerun" => self.suites.get_mut(&self.view.head).unwrap().push(pick("at")?),
      | "QueueFailed" => self.removals.push((pick("at")?, "merge_conflict")),
      | "RemovedByHand" => self.removals.push((pick("at")?, "manual")),
      | other => panic!("unexpected merge-line ejection event {other}"),
    }
    self.view.arms = self.arms();
    self.observed.borrow_mut().push((step.action_taken.clone(), self.view.clone()));
    Ok(())
  }
}

fn replay(rule: Rule, test: &str) -> (Result<()>, Vec<(String, View)>) {
  let observed = Observed::default();
  let result = run_test(Replay::new(rule, Rc::clone(&observed)), Config {
    test_name:  format!("merge-line ejection {test}"),
    gen_config: TestConfig {
      spec:        workspace().join("specs/merge_line_ejection.qnt").to_str().unwrap().to_owned(),
      main:        None,
      test:        test.into(),
      max_samples: Some(1),
      seed:        "0x2331".into(),
    },
  });
  let states = observed.borrow().clone();
  (result, states)
}

fn arms(states: &[(String, View)]) -> Vec<(u64, bool)> {
  states.iter().map(|(_, view)| (view.head, view.arms)).collect()
}

#[test]
fn merge_line_releases_only_a_head_pushed_after_the_removal() {
  let (result, states) = replay(Rule::Cli, "commitRemovalPushTest");
  result.unwrap();
  assert_eq!(arms(&states), [
    (1, true),
    (1, true),
    (1, false),
    (1, false),
    (2, true),
    (1, false),
    (1, false),
    (3, true)
  ]);

  let (result, states) = replay(Rule::Cli, "truncatedHistoryTest");
  result.unwrap();
  assert_eq!(arms(&states), [(1, true), (1, false), (1, false), (1, false), (1, false), (2, true)]);

  let (result, states) = replay(Rule::Cli, "sameSecondTest");
  result.unwrap();
  assert_eq!(arms(&states), [(1, true), (1, true), (1, false), (2, false)]);
}

#[test]
fn list_position_blocks_a_head_committed_before_the_removal() {
  let (result, states) = replay(Rule::ListPosition, "commitRemovalPushTest");
  let error = result.expect_err("step 4 Pushed must detect that arms stayed false");
  assert!(error.to_string().contains("State invariant failed"), "step 4 Pushed, arms must diverge: {error:#}");
  assert_eq!(states.len(), 5, "first divergence must be step 4 Pushed (arms)");
  assert_eq!(states[4], ("Pushed".into(), View { head: 2, arms: false }), "step 4 Pushed blocked the new head");
}
