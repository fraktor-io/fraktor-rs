// SPDX-License-Identifier: Apache-2.0
use std::{cell::RefCell, path::Path, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use workflows_domain::draft_skip::{
  inventory_issues, DraftCheck, InventoryIssue, RequiredCheck, RequiredGuard, SkipCandidate, SkipPolicy,
};

#[derive(Deserialize)]
struct Condition {
  present: bool,
  text:    String,
}

impl Condition {
  fn value(&self) -> Option<&str> {
    self.present.then_some(self.text.as_str())
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Check {
  id:        usize,
  name:      String,
  workflow:  String,
  condition: Condition,
  has_needs: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Required {
  name:         String,
  workflow:     String,
  guard:        Condition,
  allows_needs: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
  name:         String,
  workflow:     String,
  any_workflow: bool,
}

#[derive(Deserialize)]
struct Inventory {
  checks:   Vec<Check>,
  entries:  Vec<Entry>,
  required: Vec<Required>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Issue {
  id:   usize,
  kind: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(transparent)]
struct View(Vec<Issue>);

#[derive(Debug, Eq, PartialEq)]
struct Observation {
  action: String,
  issues: Vec<Issue>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutation {
  None,
  IgnoreWorkflow,
  IgnoreRequiredGuard,
  IgnoreRequiredNeeds,
}

struct Replay {
  mutation:     Mutation,
  observations: Rc<RefCell<Vec<Observation>>>,
}

fn issues(inventory: &Inventory, mutation: Mutation) -> Vec<Issue> {
  let cases: Vec<_> = inventory
    .checks
    .iter()
    .map(|check| {
      (check.id, SkipCandidate {
        name:      check.name.as_str(),
        workflow:  check.workflow.as_str(),
        condition: check.condition.value(),
        has_needs: check.has_needs,
      })
    })
    .collect();
  let mut checks: Vec<_> = inventory
    .entries
    .iter()
    .map(|entry| DraftCheck {
      name:     &entry.name,
      workflow: (!entry.any_workflow && mutation != Mutation::IgnoreWorkflow).then_some(entry.workflow.as_str()),
      policy:   SkipPolicy::Optional,
    })
    .collect();
  let mut required: Vec<_> = inventory
    .required
    .iter()
    .map(|entry| RequiredCheck {
      name:     entry.name.as_str(),
      workflow: entry.workflow.as_str(),
      guard:    entry.guard.value().map(|condition| RequiredGuard {
        condition,
        allows_needs: entry.allows_needs || mutation == Mutation::IgnoreRequiredNeeds,
      }),
    })
    .collect();
  if mutation == Mutation::IgnoreRequiredGuard {
    // Treating required pairs like optional pairs reproduces the original faulty inventory check.
    checks.extend(required.drain(..).map(|entry| DraftCheck {
      name:     entry.name,
      workflow: Some(entry.workflow),
      policy:   SkipPolicy::Optional,
    }));
  }
  inventory_issues(&cases, &required, &checks)
    .into_iter()
    .map(|(id, issue)| Issue {
      id,
      kind: match issue {
        | InventoryIssue::Unregistered => "unregistered",
        | InventoryIssue::RequiredMaySkip => "required",
      }
      .into(),
    })
    .collect()
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["issues"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let input = step.nondet_picks.get("input").expect("trace must include the candidate checks and table");
    let inventory = Inventory::deserialize(input.clone())?;
    self
      .observations
      .borrow_mut()
      .push(Observation { action: step.action_taken.clone(), issues: issues(&inventory, self.mutation) });
    Ok(())
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self(driver.observations.borrow().last().expect("replayed inventory").issues.clone()))
  }
}

fn replay(mutation: Mutation) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let driver = Replay { mutation, observations: Rc::clone(&observations) };
  let spec = Path::new(env!("CARGO_MANIFEST_DIR")).join("specs/draft_skip.qnt");
  let result = run_test(driver, Config {
    test_name:  "draft skip inventory".into(),
    gen_config: RunConfig {
      spec:        spec.to_string_lossy().into(),
      main:        None,
      init:        Some("replayInit".into()),
      step:        Some("replayStep".into()),
      max_samples: Some(1),
      max_steps:   Some(7),
      seed:        "0x2267".into(),
    },
  });
  (result, observations)
}

#[test]
fn replays_draft_skip_inventory() {
  let (result, observations) = replay(Mutation::None);
  result.expect("the workflow domain must report every issue in inventory order");
  assert_eq!(observations.borrow().len(), 8, "all eight inventories must reach the production checker");
}

#[test]
fn rejects_matching_a_name_from_the_wrong_workflow() {
  let (result, observations) = replay(Mutation::IgnoreWorkflow);
  let error = result.expect_err("step 2 must reject the Lean Verify job using a Main PR CI check name");
  assert!(error.to_string().contains("State invariant failed"), "step 2 must diverge on issues: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 3, "the wrong-workflow pair must be the first divergence at step 2");
  assert_eq!(
    observations[2],
    Observation { action: "replayStep".into(), issues: vec![] },
    "step 2 accepted check 1 from Lean Verify instead of reporting it unregistered",
  );
}

#[test]
fn rejects_accepting_a_changed_required_guard() {
  let (result, observations) = replay(Mutation::IgnoreRequiredGuard);
  let error = result.expect_err("step 3 must reject the changed Lean Verify Gate guard");
  assert!(error.to_string().contains("State invariant failed"), "step 3 must diverge on issues: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 4, "the changed required guard must be the first divergence at step 3");
  assert_eq!(
    observations[3],
    Observation { action: "replayStep".into(), issues: vec![Issue { id: 6, kind: "unregistered".into() }] },
    "step 3 retained unregistered check 6 but omitted the required-guard issue for check 3",
  );
}

#[test]
fn rejects_ignoring_required_dependencies() {
  let (result, observations) = replay(Mutation::IgnoreRequiredNeeds);
  let error = result.expect_err("step 4 must reject the new dependency of Run CI / pr-ci-jobs");
  assert!(error.to_string().contains("State invariant failed"), "step 4 must diverge on issues: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 5, "the new required dependency must be the first divergence at step 4");
  assert_eq!(
    observations[4],
    Observation { action: "replayStep".into(), issues: vec![] },
    "step 4 accepted check 4 with a new dependency instead of reporting a required-guard issue",
  );
}
