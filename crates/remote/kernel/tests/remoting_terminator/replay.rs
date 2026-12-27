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

//! Replay of `specs/interface/remoting_terminator_contract.qnt` on the actor and the real `/system`
//! guardian: once driven by the replay, and once on threads.

use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc};

use fraktor_actor_kernel::kernel::Done;
use fraktor_remote_kernel::kernel::shutdown::RemotingTerminator;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use super::{
  terminator_host::{Phase, SystemLife},
  ShutdownRefused, TerminatorHost, View,
};

/// The step at which the code and the walk part.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  /// The last state on which both agreed. `None` when they part at the start.
  before: Option<View>,
  expected: View,
  actual: View,
}

#[derive(Debug, Default)]
struct Log {
  action: String,
  actions: BTreeSet<String>,
  agreed: Option<View>,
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
      log.agreed = Some(actual.state);
      return true;
    }
    let divergence =
      Divergence { action: log.action.clone(), before: log.agreed, expected: model.state, actual: actual.state };
    log.divergence.get_or_insert(divergence);
    false
  }
}

struct Walk {
  driven: bool,
  host: Option<TerminatorHost>,
  log: Rc<RefCell<Log>>,
}

impl Walk {
  fn host(&mut self) -> &mut TerminatorHost {
    self.host.as_mut().expect("the walk has started")
  }

  fn restart(&mut self) {
    if let Some(mut host) = self.host.take() {
      host.finish();
    }
    self.host = Some(TerminatorHost::new(self.driven, RemotingTerminator::props));
    self.log.borrow_mut().agreed = None;
  }
}

impl ReplayDriver for Walk {
  type State = Comparison;

  /// A mutant changes what the walk expects. The code gets the same input as for the rule it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    let action = step.action_taken().to_owned();
    match action.as_str() {
      | "init" | "mutantRegisterBeforeInternals" => self.restart(),
      | "receiveInternals" => self.host().receive_internals(),
      | "terminateSystem" | "mutantFlushBeforeDaemonDone" => self.host().terminate_system(),
      | "daemonAnswers" => self.host().daemon_answers(),
      | "transportCompletes" => self.host().end_transport(Ok(Done)),
      | "transportFails" | "mutantDropHookDoneOnFailure" => self.host().end_transport(Err(ShutdownRefused)),
      | other => panic!("the driver does not know the action `{other}`"),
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

fn replay(driven: bool, init: &str, step: &str, entry: &str) -> (ReplayResult<()>, Rc<RefCell<Log>>) {
  let log = Rc::new(RefCell::new(Log::default()));
  let walk = Walk { driven, host: None, log: Rc::clone(&log) };
  let outcome = match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("remoting_terminator_contract/{entry}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, walk)
    },
    | ReplayMode::Live => run_test(
      walk,
      Config {
        test_name: format!("remoting_terminator {entry}"),
        gen_config: RunConfig {
          spec: "specs/interface/remoting_terminator_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(20),
          max_steps: Some(8),
          seed: "0x453".to_owned(),
        },
      },
    ),
  };
  (outcome, log)
}

fn assert_follows(driven: bool) {
  let (outcome, log) = replay(driven, "init", "step", "init");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  let actions =
    ["init", "receiveInternals", "terminateSystem", "daemonAnswers", "transportCompletes", "transportFails"];
  assert_eq!(log.actions, actions.map(str::to_owned).into());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remoting_terminator_matches_quint_spec() {
  assert_follows(true);
}

/// The same walks on threads: the dispatchers run the guardians, the actor and the future of the transport.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remoting_terminator_matches_quint_spec_on_threads() {
  assert_follows(false);
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and the test
/// names the whole state on both sides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remoting_terminator_rejects_each_mutant() {
  let (outcome, log) = replay(true, "mutantRegisterBeforeInternals", "step", "mutantRegisterBeforeInternals");
  assert_eq!(
    log.borrow().divergence,
    Some(Divergence {
      action: "mutantRegisterBeforeInternals".to_owned(),
      before: None,
      expected: View { registrations: 1, ..View::INITIAL },
      actual: View::INITIAL,
    }),
    "the hook is registered with the internals, and not before: {outcome:?}"
  );

  let (outcome, log) = replay(true, "init", "mutantFlushStep", "mutantFlushStep");
  let divergence = log.borrow().divergence.clone().expect("the walk flushes too early");
  let before = divergence.before.expect("a registered terminator");
  assert_eq!((before.phase, before.registrations), (Phase::Idle, 1));
  let asked = View { phase: Phase::WaitDaemonShutdown, system: SystemLife::Stopping, daemon_hooks: 1, ..before };
  assert_eq!(
    divergence,
    Divergence {
      action: "mutantFlushBeforeDaemonDone".to_owned(),
      before: Some(before),
      expected: View { phase: Phase::WaitTransportShutdown, transport_shutdowns: 1, ..asked },
      actual: View { transport_shutdowns: 0, ..asked },
    },
    "the transport waits for the daemon: {outcome:?}"
  );

  let (outcome, log) = replay(true, "init", "mutantDropStep", "mutantDropStep");
  let divergence = log.borrow().divergence.clone().expect("the walk keeps the answer back");
  let before = divergence.before.expect("a transport that shuts down");
  assert_eq!((before.phase, before.transport_shutdowns), (Phase::WaitTransportShutdown, 1));
  let ended = View { phase: Phase::Finished, system: SystemLife::Ended, ..before };
  assert_eq!(
    divergence,
    Divergence {
      action: "mutantDropHookDoneOnFailure".to_owned(),
      before: Some(before),
      expected: View { hook_dones: 0, ..ended },
      actual: View { hook_dones: 1, ..ended },
    },
    "a failed transport still completes the hook: {outcome:?}"
  );
}
