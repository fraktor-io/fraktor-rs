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

use fraktor_remote_testkit::testconductor::throttle_domain::Direction;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use super::{ConnectionHost, End, View};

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
  view: Option<View>,
  /// The view after each action.
  seen: Vec<(String, View)>,
  divergence: Option<Divergence>,
}

impl Log {
  fn saw(&self, what: impl Fn(&View) -> bool) -> bool {
    self.seen.iter().any(|(_, view)| what(view))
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
    let (expected, actual) = (model.state.clone(), actual.state.clone());
    let divergence = Divergence { action: log.action.clone(), expected, actual };
    log.divergence.get_or_insert(divergence);
    false
  }
}

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Side {
  Send,
  Receive,
  Both,
}

struct Walk {
  host: Option<ConnectionHost>,
  log: Rc<RefCell<Log>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
}

fn direction(step: &dyn StepView) -> Direction {
  match pick(step, "direction") {
    | Side::Send => Direction::Send,
    | Side::Receive => Direction::Receive,
    | Side::Both => Direction::Both,
  }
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
    let action = step.action_taken().to_owned();
    if action == "init" {
      self.finish();
      self.host = Some(ConnectionHost::new());
    }
    let host = self.host.as_mut().unwrap_or_else(|| panic!("`{action}` comes before `init`"));
    match action.as_str() {
      | "init" => {},
      | "say" | "mutantDropRefuses" | "mutantNoLoan" => host.say(pick(step, "tokens")),
      | "hear" | "mutantOvertakes" => host.hear(pick(step, "tokens")),
      | "throttle" => host.throttle(direction(step)),
      | "blackhole" | "mutantBothDirections" => host.blackhole(direction(step)),
      | "passThrough" | "mutantKeepsWaiting" => host.pass_through(direction(step)),
      | "later" => host.later(),
      | "confirmedClose" | "mutantEndsBeforeWrite" => host.confirmed_close(),
      | "read" => host.read(),
      | "mutantLosesUnread" => host.end("b", false),
      | "disconnect" => host.end(&pick::<String>(step, "node"), false),
      | "abort" | "mutantAbortIsGraceful" => host.end(&pick::<String>(step, "node"), true),
      | "connect" | "mutantForgetsRule" => host.connect(),
      | "peerConnects" | "mutantAcceptsDropped" | "mutantSkipsWait" => host.peer_connects(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    let view = host.view();
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.clone());
    log.seen.push((action.clone(), view.clone()));
    log.action = action;
    log.view = Some(view);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    let state = self.log.borrow().view.clone().expect("the walk has started");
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
      let entry = format!("remote_testconductor_fault_injection_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remote_testconductor_fault_injection {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_testconductor_fault_injection_contract.qnt".into(),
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

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_fault_injection_matches_quint_spec() {
  let (outcome, log) = replay("step");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  let actions = [
    "init",
    "say",
    "hear",
    "throttle",
    "blackhole",
    "passThrough",
    "later",
    "confirmedClose",
    "read",
    "disconnect",
    "abort",
    "connect",
    "peerConnects",
  ];
  assert_eq!(log.actions, actions.map(str::to_owned).into());

  let (outcome, log) = replay("throttledStep");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the throttled walk");
  outcome.expect("the replay runs to its end");
  assert!(log.saw(|view| view.refused > 0), "a bucket refuses a write");
  assert!(log.saw(|view| view.heard_by_a > 0) && log.saw(|view| view.heard_by_b > 0));

  let (outcome, log) = replay("peerConnectsStep");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk of the node that connects to `a`");
  outcome.expect("the replay runs to its end");
  let of_peer = || log.seen.iter().filter(|(action, _)| action == "peerConnects").map(|(_, view)| view.end_of_b);
  assert!(of_peer().any(|end| end == End::PeerClosed), "`a` drops `b`, and does not get its connection");
  assert!(of_peer().any(|end| end == End::Open), "`a` gets the connection of `b`, or lets it wait");
  let after =
    |name: &str, what: &dyn Fn(&View) -> bool| log.seen.iter().any(|(action, view)| action == name && what(view));
  assert!(after("passThrough", &|view| view.heard_by_a > 0), "a command gives `a` the connection that has waited");
  assert!(after("blackhole", &|view| view.end_of_b == End::PeerClosed), "a command ends the connection that waits");
  let unheard = |view: &View| view.end_of_a == End::Open && view.end_of_b != End::Open;
  assert!(after("disconnect", &unheard), "`a` hears nothing of the end of a connection that waits");
  assert!(after("abort", &unheard), "`a` hears nothing of the reset of a connection that waits");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_half_close_matches_quint_spec() {
  let (outcome, log) = replay("halfCloseStep");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk of the closing ends");
  outcome.expect("the replay runs to its end");
  let saw = |what: &dyn Fn(&View) -> bool| log.saw(what);
  assert!(saw(&|view| view.end_of_b == End::Closed && view.end_of_a == End::Open), "`a` still has to read");
  assert!(saw(&|view| view.end_of_a == End::ConfirmedClosed), "the end of `b` confirms the close");

  let (outcome, log) = replay("pendingWriteStep");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk of the write that waits");
  outcome.expect("the replay runs to its end");
  let saw = |view: &View| view.heard_by_b > 0 && view.end_of_b == End::PeerClosed;
  assert!(log.saw(saw), "the write goes before the end of the output");
}

/// Replays the walks of `mutant`, and returns where they part from the code.
fn divergence_of(mutant: &str) -> Divergence {
  let (outcome, log) = replay(&format!("{mutant}Step"));
  let divergence = log.borrow().divergence.clone();
  divergence.unwrap_or_else(|| panic!("`{mutant}` agrees with the code: {outcome:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_testconductor_fault_injection_rejects_each_mutant() {
  // The other direction is not ruled, so the code delivers what the mutant drops.
  let Divergence { action, expected, actual } = divergence_of("mutantBothDirections");
  assert!(["say", "hear"].contains(&action.as_str()), "{action}");
  assert_eq!((expected.heard_by_a, expected.heard_by_b), (0, 0));
  assert!(actual.heard_by_a + actual.heard_by_b > 0, "{actual:?}");

  // A dropped write counts as written.
  let Divergence { action, expected, actual } = divergence_of("mutantDropRefuses");
  assert_eq!(action, "mutantDropRefuses");
  assert!(expected.refused > 0);
  assert_eq!((actual.refused, actual.heard_by_b), (0, 0));

  // A payload above the capacity borrows from a bucket that is not empty.
  let Divergence { action, expected, actual } = divergence_of("mutantNoLoan");
  assert_eq!(action, "mutantNoLoan");
  assert_eq!((expected.refused, expected.heard_by_b), (12, 0));
  assert_eq!((actual.refused, actual.heard_by_b), (0, 12));

  // What comes later waits behind what is held back.
  let Divergence { action, expected, actual } = divergence_of("mutantOvertakes");
  assert_eq!(action, "mutantOvertakes");
  assert!(expected.heard_by_a > 0);
  assert_eq!(actual.heard_by_a, 0);

  // The end of a throttle delivers what waits.
  let Divergence { action, expected, actual } = divergence_of("mutantKeepsWaiting");
  assert_eq!(action, "mutantKeepsWaiting");
  assert_eq!(expected.heard_by_a, 0);
  assert!(actual.heard_by_a > 0);

  // The other node sees a reset as an error.
  let Divergence { action, expected, actual } = divergence_of("mutantAbortIsGraceful");
  assert_eq!(action, "mutantAbortIsGraceful");
  assert!([expected.end_of_a, expected.end_of_b].contains(&End::PeerClosed));
  assert!([actual.end_of_a, actual.end_of_b].contains(&End::ErrorClosed));

  // A new connection follows the last command.
  let Divergence { action, expected, actual } = divergence_of("mutantForgetsRule");
  assert!(["say", "hear"].contains(&action.as_str()), "{action}");
  assert!(expected.heard_by_a + expected.heard_by_b > 0);
  assert_eq!((actual.heard_by_a, actual.heard_by_b), (0, 0));

  // A node does not get a connection from the node that it drops.
  let Divergence { action, expected, actual } = divergence_of("mutantAcceptsDropped");
  assert_eq!(action, "mutantAcceptsDropped");
  assert_eq!((expected.end_of_a, expected.end_of_b), (End::Open, End::Open));
  assert_eq!((actual.end_of_a, actual.end_of_b), (End::Open, End::PeerClosed));

  // A node gets a new connection only with a command for what it receives.
  let Divergence { action, expected, actual } = divergence_of("mutantSkipsWait");
  assert_eq!(action, "hear");
  assert!(expected.heard_by_a > 0);
  assert_eq!((actual.heard_by_a, actual.end_of_a, actual.end_of_b), (0, End::Open, End::Open));

  // What has arrived is read before the close is confirmed.
  let Divergence { action, expected, actual } = divergence_of("mutantLosesUnread");
  assert_eq!(action, "mutantLosesUnread");
  assert_eq!((expected.end_of_a, expected.end_of_b), (End::ConfirmedClosed, End::Closed));
  assert_eq!((actual.end_of_a, actual.end_of_b), (End::Open, End::Closed));

  // The write that waits goes before the end of the output.
  let Divergence { action, expected, actual } = divergence_of("mutantEndsBeforeWrite");
  assert_eq!(action, "mutantEndsBeforeWrite");
  assert_eq!(expected.end_of_b, End::PeerClosed);
  assert_eq!(actual.end_of_b, End::Open);
  assert!(actual.refused > 0);
}
