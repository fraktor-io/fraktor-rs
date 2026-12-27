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

//! Replay of `specs/interface/remote_system_daemon_contract.qnt` on the daemon of a real actor system.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, thread};

use fraktor_remote_kernel::kernel::remote_daemon::RemoteSystemDaemon;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;
use serde::{de::DeserializeOwned, Deserialize};

use super::{DaemonHost, Ending, Outcome, Request, Supervisor, Trust, View};
use crate::remote_system_daemon::mbt_support_test::{run_mbt, Walks};

const SPEC: &str = "specs/interface/remote_system_daemon_contract.qnt";

/// The step at which the code and the walk part.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  /// The last state on which both agreed.
  before: View,
  expected: View,
  actual: View,
}

#[derive(Debug, Default)]
struct Log {
  action: String,
  actions: BTreeSet<String>,
  outcomes: Vec<Outcome>,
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
      if !log.outcomes.contains(&actual.state.outcome) {
        log.outcomes.push(actual.state.outcome);
      }
      log.agreed = Some(actual.state.clone());
      return true;
    }
    let divergence = Divergence {
      action: log.action.clone(),
      before: log.agreed.clone().expect("both agree on the start"),
      expected: model.state.clone(),
      actual: actual.state.clone(),
    };
    log.divergence.get_or_insert(divergence);
    false
  }
}

struct Walk {
  host: Option<DaemonHost>,
  current: Option<View>,
  log: Rc<RefCell<Log>>,
}

impl Walk {
  fn restart(&mut self, trust: Trust) {
    self.finish();
    self.host = Some(DaemonHost::with_daemon(trust, RemoteSystemDaemon::start));
  }

  /// Ends the system of the walk so far. One whose children are held would end only after a timeout.
  fn finish(&mut self) {
    if let Some(mut host) = self.host.take() {
      host.finish();
    }
  }

  fn host(&mut self) -> &mut DaemonHost {
    self.host.as_mut().expect("the walk has started")
  }
}

impl Drop for Walk {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.finish();
    }
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} picks {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{name}: {error}"))
}

impl ReplayDriver for Walk {
  type State = Comparison;

  /// A mutant changes what the walk expects. The daemon gets the same input as for the rule it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult<()> {
    let action = step.action_taken().to_owned();
    match action.as_str() {
      | "init" => self.restart(pick::<Trust>(step, "trust")),
      | "deploy" => self.host().deploy(pick(step, "child"), pick::<Request>(step, "request")),
      | "mutantDeployUntrusted" | "mutantDeployTerminating" => {
        self.host().deploy(pick(step, "child"), Request::ListedClass);
      },
      | "creationStarts" => self.host().start_creation(pick(step, "child")),
      | "creationEnds" => self.host().end_creation(pick::<Ending>(step, "ending")),
      | "mutantWatchTooLate" => self.host().end_creation(Ending::Ended),
      | "mutantUnwindLosesHook" => self.host().end_creation(Ending::Fatal),
      | "childEnds" | "mutantKeepWatch" => self.host().end_child(pick(step, "child")),
      | "supervisorEnds" => self.host().end_supervisor(pick::<Supervisor>(step, "supervisor")),
      | "terminationHook" | "mutantEarlyDone" | "mutantHookPassesCreation" => self.host().hook(),
      | "addressTerminates" => self.host().end_address(pick::<Supervisor>(step, "supervisor")),
      | "selectChild" => self.host().select_child(pick(step, "child")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.current = Some(self.host().view());
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.clone());
    log.action = action;
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Comparison> {
    let state = self.current.clone().expect("the walk has started");
    Ok(Comparison { state, log: Some(Rc::clone(&self.log)) })
  }
}

fn replay(step: &str, entry: &str) -> (ReplayResult<()>, Rc<RefCell<Log>>) {
  let log = Rc::new(RefCell::new(Log::default()));
  let walk = || Walk { host: None, current: None, log: Rc::clone(&log) };
  let (max_samples, max_steps) = if step == "step" { (30, 12) } else { (10, 8) };
  let entry = format!("remote_system_daemon_contract/{entry}");
  let outcome = run_mbt(SPEC, &Walks { entry: &entry, step, seed: "0x453", max_samples, max_steps }, walk);
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_system_daemon_matches_quint_spec() {
  let (outcome, log) = replay("step", "init");
  let log = log.borrow();
  assert_eq!(log.divergence, None, "the code parts from the walk");
  outcome.expect("the replay runs to its end");
  let actions = [
    "init",
    "deploy",
    "creationStarts",
    "creationEnds",
    "childEnds",
    "supervisorEnds",
    "terminationHook",
    "addressTerminates",
    "selectChild",
  ];
  assert_eq!(log.actions, actions.map(str::to_owned).into());
  for outcome in [
    Outcome::Quiet,
    Outcome::Created,
    Outcome::Failed,
    Outcome::Unwound,
    Outcome::RefusedUntrusted,
    Outcome::RefusedClass,
    Outcome::RefusedPath,
    Outcome::RefusedTerminating,
    Outcome::Reached,
    Outcome::Missed,
  ] {
    assert!(log.outcomes.contains(&outcome), "no walk comes to {outcome:?}");
  }
}

fn divergence_of(step: &str, action: &str) -> Divergence {
  let (outcome, log) = replay(step, step);
  let divergence = log.borrow().divergence.clone().expect("the walk breaks a rule");
  assert_eq!(divergence.action, action, "{outcome:?}");
  divergence
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and the test
/// names the whole state on both sides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_system_daemon_rejects_each_mutant() {
  // The daemon that goes on watching the supervisor of the child that was its last one.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantKeepWatchStep", "mutantKeepWatch");
  assert_eq!(expected.watched, before.watched, "the mutant leaves the watch as it was");
  let ended: Vec<usize> = before.running.difference(&actual.running).copied().collect();
  let [ended] = ended[..] else { panic!("one child ends, and not {ended:?}") };
  let supervisor = DaemonHost::supervisor_of(ended);
  assert!(actual.running.iter().all(|child| DaemonHost::supervisor_of(*child) != supervisor));
  let mut watched = before.watched;
  assert!(watched.remove(&supervisor), "the supervisor of a child is watched");
  assert_eq!(actual, View { watched, ..expected }, "the last child takes the watch with it");

  // The daemon that takes a deployment in untrusted mode.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantUntrustedStep", "mutantDeployUntrusted");
  assert_eq!((expected.outcome, expected.running.len(), expected.watched.len()), (Outcome::Created, 1, 1));
  assert_eq!(actual, View { outcome: Outcome::RefusedUntrusted, ..before }, "an untrusted node deploys nothing");

  // The daemon that takes a deployment after the termination hook.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantTerminatingStep", "mutantDeployTerminating");
  assert_eq!((expected.outcome, expected.running.len()), (Outcome::Created, 1));
  assert_eq!(actual, View { outcome: Outcome::RefusedTerminating, ..before }, "nothing starts after the hook");

  // The daemon that is done with the hook while it has children.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantEarlyDoneStep", "mutantEarlyDone");
  assert!(!before.running.is_empty(), "the hook finds a child");
  assert_eq!((expected.hook_dones, &expected.stopping), (1, &before.running));
  assert_eq!(actual, View { hook_dones: 0, ..expected }, "the hook waits for the children");

  // The hook that is done while another thread creates a child.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantHookPassesStep", "mutantHookPassesCreation");
  assert_eq!((before.creating.len(), before.hook_waits), (1, false), "a creation is open");
  assert_eq!((expected.hook_dones, expected.hook_waits), (1, false));
  assert_eq!(actual, View { hook_waits: true, ..before }, "the hook waits for the switch");

  // The supervisor that is watched after the end of its only child.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantWatchTooLateStep", "mutantWatchTooLate");
  assert_eq!((before.creating.len(), before.watched.len()), (1, 0), "the first child is being created");
  assert_eq!((expected.watched.len(), expected.outcome), (1, Outcome::Created));
  assert_eq!(actual, View { watched: before.watched, ..expected }, "the watch ends with the child");

  // The creation that unwinds and leaves the hook waiting.
  let Divergence { before, expected, actual, .. } = divergence_of("mutantUnwindStep", "mutantUnwindLosesHook");
  assert!(before.hook_waits, "a hook waits for the creation");
  assert_eq!((expected.hook_dones, expected.hook_waits, expected.outcome), (0, true, Outcome::Unwound));
  assert_eq!(actual, View { hook_waits: false, hook_dones: 1, ..expected }, "the hook gets the switch");
}
