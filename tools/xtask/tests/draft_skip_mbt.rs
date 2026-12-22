// SPDX-License-Identifier: Apache-2.0
use std::{cell::RefCell, path::Path, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use workflows_domain::draft_skip::{is_registered, DraftCheck, SkipPolicy};

#[derive(Debug, Clone, Deserialize, Eq, PartialEq)]
struct Check {
  name:     String,
  workflow: String,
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
  checks:  Vec<Check>,
  entries: Vec<Entry>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(transparent)]
struct View {
  accepted: bool,
}

#[derive(Debug, Eq, PartialEq)]
struct Observation {
  action:   String,
  checks:   Vec<Check>,
  accepted: bool,
}

struct Replay {
  ignore_workflow: bool,
  observations:    Rc<RefCell<Vec<Observation>>>,
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["accepted"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let input = step.nondet_picks.get("input").expect("trace must include the candidate checks and table");
    let inventory = Inventory::deserialize(input.clone())?;
    let rules: Vec<_> = inventory
      .entries
      .iter()
      .map(|entry| DraftCheck {
        name:     &entry.name,
        workflow: (!self.ignore_workflow && !entry.any_workflow).then_some(entry.workflow.as_str()),
        policy:   SkipPolicy::Optional,
      })
      .collect();
    let accepted = inventory.checks.iter().all(|check| is_registered(&check.name, &check.workflow, &rules));
    self.observations.borrow_mut().push(Observation {
      action: step.action_taken.clone(),
      checks: inventory.checks,
      accepted,
    });
    Ok(())
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(Self { accepted: driver.observations.borrow().last().expect("replayed inventory").accepted })
  }
}

fn replay(ignore_workflow: bool, steps: usize) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let observations = Rc::new(RefCell::new(Vec::new()));
  let driver = Replay { ignore_workflow, observations: Rc::clone(&observations) };
  let spec = Path::new(env!("CARGO_MANIFEST_DIR")).join("specs/draft_skip.qnt");
  let result = run_test(driver, Config {
    test_name:  "draft skip inventory".into(),
    gen_config: RunConfig {
      spec:        spec.to_string_lossy().into(),
      main:        None,
      init:        Some("replayInit".into()),
      step:        Some("replayStep".into()),
      max_samples: Some(1),
      max_steps:   Some(steps),
      seed:        "0x2267".into(),
    },
  });
  (result, observations)
}

#[test]
fn replays_draft_skip_inventory() {
  let (result, observations) = replay(false, 4);
  result.expect("the workflow domain must accept exactly the registered inventories");
  let verdicts: Vec<_> = observations.borrow().iter().map(|observation| observation.accepted).collect();
  assert_eq!(verdicts, [true, true, false, false, false], "all five inventories must reach the production matcher");
}

#[test]
fn rejects_matching_a_name_from_the_wrong_workflow() {
  let (result, observations) = replay(true, 4);
  let error = result.expect_err("step 2 must reject the Lean Verify job using a Main PR CI check name");
  assert!(error.to_string().contains("State invariant failed"), "step 2 verdict divergence: {error:#}");
  let observations = observations.borrow();
  assert_eq!(observations.len(), 3, "the wrong-workflow pair must be the first divergence at step 2");
  assert_eq!(
    observations[2],
    Observation {
      action:   "replayStep".into(),
      checks:   vec![Check { name: "Run CI / schedule-gate".into(), workflow: "Lean Verify".into() }],
      accepted: true,
    },
    "step 2 (replayStep) accepted a Main PR CI check name from Lean Verify instead of rejecting it"
  );
}
