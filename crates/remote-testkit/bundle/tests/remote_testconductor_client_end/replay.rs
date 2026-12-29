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
use serde::Deserialize;

use super::{Answer, EndHost, View};

/// Where a walk parts from the code first.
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
    let divergence = Divergence { action: log.action.clone(), expected: model.state, actual: actual.state };
    log.divergence.get_or_insert(divergence);
    false
  }
}

#[derive(Default)]
struct Walk {
  host: Option<RefCell<EndHost>>,
  log: Rc<RefCell<Log>>,
}

impl Walk {
  fn finish(&mut self) {
    if let Some(host) = self.host.take() {
      host.into_inner().finish();
    }
  }
}

impl ReplayDriver for Walk {
  type State = Comparison;

  /// A mutant changes what the walk expects. The code gets the same input as for the rule it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    let action = step.action_taken();
    if action == "init" {
      self.finish();
      self.host = Some(RefCell::new(EndHost::new(RoleName::new("b"))));
    }
    let host = self.host.as_mut().unwrap_or_else(|| panic!("`{action}` comes before `init`")).get_mut();
    match action {
      | "init" | "rest" => {},
      | "command" => host.command(),
      | "ignoredCommand" => host.ignored_command(),
      | "lose" | "mutantForgetsRequester" | "mutantServerOutlivesClient" => host.lose(),
      | "shutdown" | "mutantShutdownSkipsCleanUp" => host.shutdown(false),
      | "shutdownWithAbort" | "mutantAbortCleansUp" => host.shutdown(true),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    let mut log = self.log.borrow_mut();
    log.action = action.to_owned();
    log.actions.insert(action.to_owned());
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    let state = self.host.as_ref().expect("a walk starts with `init`").borrow_mut().view();
    Ok(Comparison { state, log: Some(Rc::clone(&self.log)) })
  }
}

impl Drop for Walk {
  fn drop(&mut self) {
    self.finish();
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

fn replay(step: &str) -> (ReplayResult<()>, Log) {
  let walk = Walk::default();
  let log = Rc::clone(&walk.log);
  let outcome = match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("remote_testconductor_client_end_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remote_testconductor_client_end {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_testconductor_client_end_contract.qnt".into(),
          main: None,
          init: Some("init".to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(60),
          max_steps: Some(6),
          seed: "0x459".to_owned(),
        },
      },
    ),
  };
  (outcome, log.take())
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_client_end_matches_quint_spec() {
  let (outcome, log) = replay("step");
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  let every_action = ["init", "command", "ignoredCommand", "lose", "shutdown", "shutdownWithAbort", "rest"];
  assert_eq!(log.actions, every_action.map(str::to_owned).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_client_end_rejects_each_mutant() {
  let view = |answer, server_runs, cleaned_up| View { answer, server_runs, cleaned_up };
  let lost = view(Answer::Disconnected, false, false);
  let mutants = BTreeMap::from([
    // Whoever waits for the command is told that the client has gone.
    ("mutantForgetsRequester", (view(Answer::Awaited, false, false), lost)),
    // The server stops with its connection.
    ("mutantServerOutlivesClient", (view(Answer::Disconnected, true, false), lost)),
    // An abort does not run the coordinated shutdown, and a shutdown does.
    ("mutantAbortCleansUp", (view(Answer::Confirmed, false, true), view(Answer::Confirmed, false, false))),
    ("mutantShutdownSkipsCleanUp", (view(Answer::Confirmed, false, false), view(Answer::Confirmed, false, true))),
  ]);
  for (mutant, (expected, actual)) in mutants {
    let (_, log) = replay(&format!("{mutant}Step"));
    assert_eq!(log.divergence, Some(Divergence { action: mutant.to_owned(), expected, actual }), "`{mutant}`");
  }
}
