// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  path::Path,
  rc::Rc,
};

use fraktor_remote_testkit::testconductor::RoleName;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{StartupHost, View};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  expected: View,
  actual: View,
}

#[derive(Debug, Default)]
struct Log {
  action: String,
  actions: BTreeSet<String>,
  /// How many connections a step has told to start, and how many that the startup has failed.
  told: BTreeSet<(usize, usize)>,
  divergence: Option<Divergence>,
}

#[derive(Debug, Deserialize)]
struct Comparison {
  state: View,
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl PartialEq for Comparison {
  fn eq(&self, other: &Self) -> bool {
    let (actual, model) = if self.log.is_some() { (self, other) } else { (other, self) };
    let mut log = actual.log.as_ref().expect("one side is the code under test").borrow_mut();
    if actual.state == model.state {
      return true;
    }
    let (expected, actual) = (model.state.clone(), actual.state.clone());
    let divergence = Divergence { action: log.action.clone(), expected, actual };
    log.divergence.get_or_insert(divergence);
    false
  }
}

struct Walk {
  host: Option<StartupHost>,
  log: Rc<RefCell<Log>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
}

impl ReplayDriver for Walk {
  type State = Comparison;

  /// A mutant changes what the walk expects. The code gets the same input as for the rule it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    let action = step.action_taken().to_owned();
    if action == "init" {
      if let Some(mut host) = self.host.replace(StartupHost::new(pick(step, "participants"))) {
        host.finish();
      }
    } else {
      let host = self.host.as_mut().expect("the walk has started");
      let node = RoleName::new(pick::<String>(step, "node"));
      match action.as_str() {
        | "disconnect" => host.disconnect(node),
        | "register"
        | "mutantReleaseEarly"
        | "mutantReleaseLastOnly"
        | "mutantRejectNewOnly"
        | "mutantDuplicateIsSilent"
        | "mutantStartupGoesOn" => host.register(node, &pick::<String>(step, "link")),
        | other => panic!("the driver does not know the action `{other}`"),
      }
      let view = host.view();
      self.log.borrow_mut().told.insert((told(&view.done).len(), told(&view.rejected).len()));
    }
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.clone());
    log.action = action;
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    let state = self.host.as_ref().expect("the walk has started").view();
    Ok(Comparison { state, log: Some(Rc::clone(&self.log)) })
  }
}

impl State<Walk> for Comparison {
  fn from_driver(driver: &Walk) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Walk {
  type State = Comparison;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str) -> (ReplayResult<()>, Rc<RefCell<Log>>) {
  let log = Rc::new(RefCell::new(Log::default()));
  let walk = Walk { host: None, log: Rc::clone(&log) };
  let outcome = match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("remote_testconductor_startup_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remote_testconductor_startup {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_testconductor_startup_contract.qnt".into(),
          main: None,
          init: Some("init".to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(60),
          max_steps: Some(8),
          seed: "0x459".to_owned(),
        },
      },
    ),
  };
  (outcome, log)
}

/// Returns the connections that `counts` has told something.
fn told(counts: &BTreeMap<String, u64>) -> BTreeSet<&String> {
  counts.iter().filter(|(_, count)| **count > 0).map(|(link, _)| link).collect()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_startup_matches_quint_spec() {
  let (outcome, log) = replay("step");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  assert_eq!(log.actions, ["init", "register", "disconnect"].map(str::to_owned).into());
  // Nobody, a late client, and all of two or three participants start. A duplicate alone, or with one
  // or two that wait, is refused.
  for told in [(0, 0), (1, 0), (2, 0), (3, 0), (0, 1), (0, 2), (0, 3)] {
    assert!(log.told.contains(&told), "the walks reach {told:?}");
  }
}

/// Replays the walks of `mutant`, and returns where they part from the code.
fn divergence_of(mutant: &str) -> Divergence {
  let (outcome, log) = replay(&format!("{mutant}Step"));
  let divergence = log.borrow().divergence.clone();
  divergence.unwrap_or_else(|| panic!("`{mutant}` agrees with the code: {outcome:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_startup_rejects_each_mutant() {
  let Divergence { action, expected, actual } = divergence_of("mutantReleaseEarly");
  assert_eq!(action, "mutantReleaseEarly");
  assert_eq!(told(&expected.done).len(), 1);
  assert_eq!(actual, View::quiet(), "the first participant waits for the others");

  let Divergence { action, expected, actual } = divergence_of("mutantReleaseLastOnly");
  assert_eq!(action, "mutantReleaseLastOnly");
  assert_eq!(expected.rejected, actual.rejected);
  assert!(told(&expected.done).is_subset(&told(&actual.done)));
  assert!(told(&actual.done).len() > 1, "those that have waited start as well");

  let Divergence { action, expected, actual } = divergence_of("mutantRejectNewOnly");
  assert_eq!(action, "mutantRejectNewOnly");
  assert_eq!(expected.done, actual.done);
  assert_eq!(expected.rejected.values().sum::<u64>(), 1);
  assert!(actual.rejected.values().sum::<u64>() > 1, "those that wait are told of the duplicate");

  let Divergence { action, expected, actual } = divergence_of("mutantDuplicateIsSilent");
  assert_eq!(action, "mutantDuplicateIsSilent");
  assert_eq!(expected, View::quiet());
  assert_eq!((told(&actual.done).len(), actual.rejected.values().sum::<u64>()), (0, 1), "the duplicate is refused");

  // A duplicate has ended the startup, so whoever comes next is told alone: to start, or that the name
  // is taken. The mutant makes a new client wait, or tells the waiting ones as well.
  let Divergence { action, expected, actual } = divergence_of("mutantStartupGoesOn");
  assert_eq!(action, "mutantStartupGoesOn");
  let messages = |view: &View| view.done.values().chain(view.rejected.values()).sum::<u64>();
  assert_eq!(messages(&actual), 1, "only the client that registers is told: {actual:?}");
  assert_ne!(messages(&expected), 1, "the startup goes on: {expected:?}");
}
