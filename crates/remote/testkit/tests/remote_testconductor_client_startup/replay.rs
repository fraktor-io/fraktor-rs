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

use super::{ClientHost, Startup, View};

const CONNECTING_FAILED: &str = "unexpected transition: Connecting -> Failed";
const WAITING_FAILED: &str = "unexpected transition: AwaitDone -> Failed";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  expected: View,
  actual: View,
  /// The cause that the startup of the code has failed with.
  refusal: Option<String>,
  /// The steps of the walk.
  path: Vec<String>,
}

#[derive(Debug, Default)]
struct Log {
  view: View,
  refusal: Option<String>,
  /// The steps since `init`.
  path: Vec<String>,
  /// The walks up to each step, with what the test sees after it and why the startup has failed.
  seen: BTreeSet<(Vec<String>, View, Option<String>)>,
  divergence: Option<Divergence>,
}

impl Log {
  /// Checks that a walk with the last steps `steps` leads to `startup`, and that the test is told `cause`.
  fn reaches(&self, steps: &[&str], startup: Startup, cause: Option<&str>) {
    let steps: Vec<_> = steps.iter().copied().map(str::to_owned).collect();
    let found = self.seen.iter().any(|(path, view, refusal)| {
      path.ends_with(&steps)
        && view.startup == startup
        && cause.is_none_or(|cause| refusal.as_deref().is_some_and(|text| text.contains(cause)))
    });
    assert!(found, "no walk ends with {steps:?} and {startup:?}, {cause:?}");
  }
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
    let action = log.path.last().cloned().unwrap_or_default();
    let (refusal, path) = (log.refusal.clone(), log.path.clone());
    let divergence = Divergence { action, expected: model.state, actual: actual.state, refusal, path };
    log.divergence.get_or_insert(divergence);
    false
  }
}

struct Walk {
  host: Option<ClientHost>,
  log: Rc<RefCell<Log>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
}

impl Walk {
  fn finish(&mut self) {
    if let Some(mut host) = self.host.take() {
      host.finish();
    }
  }
}

impl ReplayDriver for Walk {
  type State = Comparison;

  /// A mutant changes what the walk expects. The code gets the same input as for the rule it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    let mut action = step.action_taken().to_owned();
    if action == "init" {
      self.finish();
      self.host = Some(ClientHost::new(pick(step, "reconnects")));
      self.log.borrow_mut().path.clear();
    }
    let host = self.host.as_mut().unwrap_or_else(|| panic!("`{action}` comes before `init`"));
    match action.as_str() {
      | "init" => {},
      | "startController" => host.start_controller(),
      | "startClient" | "mutantStartsAlone" => host.start_client(),
      | "later" | "mutantIgnoresConnectionFailure" | "mutantIgnoresConnectTimeout" | "mutantIgnoresAwaitTimeout" => {
        host.later();
      },
      | "join" | "mutantIgnoresRejection" => {
        let name: String = pick(step, "name");
        if action == "join" {
          action = format!("join {name}");
        }
        host.join(RoleName::new(name));
      },
      | "ask" => host.ask(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    let mut log = self.log.borrow_mut();
    log.path.push(action);
    log.view = host.view();
    log.refusal.clone_from(&host.refusal);
    let seen = (log.path.clone(), log.view, log.refusal.clone());
    log.seen.insert(seen);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    let state = self.log.borrow().view;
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

fn replay(step: &str) -> (ReplayResult<()>, Rc<RefCell<Log>>) {
  let log = Rc::new(RefCell::new(Log::default()));
  let walk = Walk { host: None, log: Rc::clone(&log) };
  let outcome = match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("remote_testconductor_client_startup_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remote_testconductor_client_startup {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_testconductor_client_startup_contract.qnt".into(),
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

/// Replays the walks of `step`, which the code follows to their end.
fn replay_the_rules(step: &str) -> Log {
  let (outcome, log) = replay(step);
  let log = log.take();
  assert_eq!(log.divergence, None, "the code parts from the walk of `{step}`");
  outcome.expect("the replay runs to its end");
  log
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_client_startup_matches_quint_spec() {
  let log = replay_the_rules("step");
  // The second attempt is the last one.
  log.reaches(&["startClient", "later"], Startup::Refused, Some(CONNECTING_FAILED));
  // More attempts are left when the time is over.
  log.reaches(&["startClient", "later"], Startup::Pending, None);
  log.reaches(&["startClient", "later", "later"], Startup::Refused, Some(CONNECTING_FAILED));
  // The second attempt finds the controller.
  log.reaches(&["startClient", "startController", "later"], Startup::Pending, None);
  log.reaches(&["join c"], Startup::Done, None);
  log.reaches(&["startController", "startClient", "join b"], Startup::Refused, Some(WAITING_FAILED));
  assert!(log.seen.iter().any(|(_, view, _)| view.answered), "a client that takes part answers");

  let log = replay_the_rules("lateParticipantStep");
  let waits = ["startController", "startClient", "later", "later", "later"];
  log.reaches(&waits, Startup::Refused, None);
  log.reaches(&[&waits[..], &["join c", "ask"]].concat(), Startup::Refused, None);
  assert!(log.seen.iter().all(|(_, view, _)| !view.answered), "a client that has given up does not answer");
}

/// Replays the walks of `mutant`, and returns where they part from the code.
fn divergence_of(mutant: &str) -> Divergence {
  let (outcome, log) = replay(&format!("{mutant}Step"));
  let divergence = log.borrow().divergence.clone();
  divergence.unwrap_or_else(|| panic!("`{mutant}` agrees with the code: {outcome:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_client_startup_rejects_each_mutant() {
  let view = |startup, answered| View { startup, answered };

  // The last attempt fails in the first step, long before the time to connect is over.
  let Divergence { action, expected, actual, refusal, path } = divergence_of("mutantIgnoresConnectionFailure");
  assert_eq!(action, "mutantIgnoresConnectionFailure");
  assert_eq!(path, ["init", "startClient", "mutantIgnoresConnectionFailure"]);
  assert_eq!((expected, actual), (view(Startup::Pending, false), view(Startup::Refused, false)));
  assert!(refusal.is_some_and(|cause| cause.contains(CONNECTING_FAILED)), "the client goes to `Failed`");

  // Attempts are left, but the time to connect is over in the second step.
  let Divergence { action, expected, actual, refusal, path } = divergence_of("mutantIgnoresConnectTimeout");
  assert_eq!(action, "mutantIgnoresConnectTimeout");
  assert_eq!(path, ["init", "startClient", "later", "mutantIgnoresConnectTimeout"]);
  assert_eq!((expected, actual), (view(Startup::Pending, false), view(Startup::Refused, false)));
  assert!(refusal.is_some_and(|cause| cause.contains(CONNECTING_FAILED)), "the client goes to `Failed`");

  // The question of the test has the same limit, so the client shows that it has failed only when the
  // last participant comes: it does not start any more.
  let Divergence { action, expected, actual, path, .. } = divergence_of("mutantIgnoresAwaitTimeout");
  assert_eq!(action, "ask");
  assert!(path.contains(&"mutantIgnoresAwaitTimeout".to_owned()) && path.contains(&"join c".to_owned()), "{path:?}");
  assert_eq!((expected, actual), (view(Startup::Refused, true), view(Startup::Refused, false)));

  // A name that is taken ends the wait at once.
  let Divergence { action, expected, actual, refusal, .. } = divergence_of("mutantIgnoresRejection");
  assert_eq!(action, "mutantIgnoresRejection");
  assert_eq!((expected, actual), (view(Startup::Pending, false), view(Startup::Refused, false)));
  assert!(refusal.is_some_and(|cause| cause.contains(WAITING_FAILED)), "the client goes to `Failed`");

  // A client that is connected waits for the others.
  let Divergence { action, expected, actual, .. } = divergence_of("mutantStartsAlone");
  assert_eq!(action, "mutantStartsAlone");
  assert_eq!((expected, actual), (view(Startup::Done, false), view(Startup::Pending, false)));
}
