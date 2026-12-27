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

use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc};

use fraktor_remote_testkit::testconductor::RoleName;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{ControllerHost, Failure, View};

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
  faults: Vec<Failure>,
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
  host: Option<ControllerHost>,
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
    if action == "initRegistered" {
      if let Some(mut host) = self.host.replace(ControllerHost::new()) {
        host.finish();
      }
      let host = self.host.as_mut().expect("the walk has started");
      for client in pick::<BTreeSet<String>>(step, "clients") {
        host.register(&RoleName::new(client));
      }
    } else {
      let host = self.host.as_mut().expect("the walk has started");
      let node = || RoleName::new(pick::<String>(step, "node"));
      match action.as_str() {
        | "register" => host.register(&node()),
        | "enter" | "mutantLengthenDeadline" | "mutantWrongBarrierSkipsOffender" | "mutantIgnoreFailedLatch" => {
          host.enter(&node(), pick(step, "name"), pick(step, "time"));
        },
        | "remove" | "mutantResumeSetsFailed" | "mutantLastArrivedPasses" => host.remove(&node()),
        | "disconnect" | "mutantLostClientIsTold" | "mutantUnknownDisconnectFails" => host.disconnect(&node()),
        | "giveUp" => host.give_up(&node(), pick(step, "name")),
        | "timeOut" => host.time_out(),
        | other => panic!("the driver does not know the action `{other}`"),
      }
      self.log.borrow_mut().faults.push(host.view().fault);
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
      let entry = format!("remote_testconductor_barrier_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remote_testconductor_barrier {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_testconductor_barrier_contract.qnt".into(),
          main: None,
          init: Some("initRegistered".to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(100),
          max_steps: Some(10),
          seed: "0x459".to_owned(),
        },
      },
    ),
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_barrier_matches_quint_spec() {
  let (outcome, log) = replay("step");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  let actions = ["initRegistered", "register", "enter", "remove", "disconnect", "giveUp", "timeOut"];
  assert_eq!(log.actions, actions.map(str::to_owned).into());
  let faults = [
    Failure::NoFault,
    Failure::BarrierTimeout,
    Failure::FailedBarrier,
    Failure::DuplicateNode,
    Failure::WrongBarrier,
    Failure::BarrierEmpty,
    Failure::ClientLost,
  ];
  for fault in faults {
    assert!(log.faults.contains(&fault), "the walks reach {fault:?}");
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
fn remote_testconductor_barrier_rejects_each_mutant() {
  let nobody = BTreeSet::new();

  // The coordinator goes on after `BarrierEmpty`, so its next only client passes.
  let Divergence { action, expected, actual } = divergence_of("mutantResumeSetsFailed");
  assert_eq!(action, "enter");
  assert_eq!((expected.fault, actual.fault), (Failure::NoFault, Failure::NoFault));
  assert_eq!((expected.refused.len(), &expected.passed), (1, &nobody));
  assert_eq!(actual.refused, nobody, "the client is not refused");

  // The barrier ends at the shortest time that a client has named.
  let Divergence { action, expected, actual } = divergence_of("mutantLengthenDeadline");
  assert_eq!(action, "timeOut");
  assert_eq!((expected.fault, actual.fault), (Failure::BarrierTimeout, Failure::BarrierTimeout));
  assert_eq!(expected.refused, actual.refused);
  assert!(actual.waited < expected.waited, "{} seconds, not {}", actual.waited, expected.waited);

  let Divergence { action, expected, actual } = divergence_of("mutantLostClientIsTold");
  assert_eq!(action, "mutantLostClientIsTold");
  assert_eq!((expected.fault, actual.fault), (Failure::ClientLost, Failure::ClientLost));
  assert_eq!(expected.refused.difference(&actual.refused).count(), 1, "only the lost client is not told");
  assert!(actual.refused.is_subset(&expected.refused));

  let Divergence { action, expected, actual } = divergence_of("mutantLastArrivedPasses");
  assert_eq!(action, "mutantLastArrivedPasses");
  assert_eq!(expected.passed.len(), 1);
  assert_eq!(actual, View::default(), "the last arrived client leaves in silence");

  let Divergence { action, expected, actual } = divergence_of("mutantUnknownDisconnectFails");
  assert_eq!(action, "mutantUnknownDisconnectFails");
  assert_eq!(expected.fault, Failure::ClientLost);
  assert_eq!(actual, View::default(), "an unknown client fails nothing");

  let Divergence { action, expected, actual } = divergence_of("mutantWrongBarrierSkipsOffender");
  assert_eq!(action, "mutantWrongBarrierSkipsOffender");
  assert_eq!((expected.fault, actual.fault), (Failure::WrongBarrier, Failure::WrongBarrier));
  assert_eq!(actual.refused.difference(&expected.refused).count(), 1, "the offender is told as well");
  assert!(expected.refused.is_subset(&actual.refused));

  let Divergence { action, expected, actual } = divergence_of("mutantIgnoreFailedLatch");
  assert_eq!(action, "mutantIgnoreFailedLatch");
  assert_eq!((expected.fault, actual.fault), (Failure::NoFault, Failure::NoFault));
  assert_eq!(expected.refused, nobody);
  assert_eq!(actual.refused.len(), 1, "a restarted coordinator refuses each client");
}
