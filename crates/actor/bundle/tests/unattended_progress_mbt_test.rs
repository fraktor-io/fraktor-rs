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

//! Replays `../kernel/specs/boundary/unattended_progress_boundary.qnt` on systems that
//! `TokioRuntimeSetup` starts on real runtimes with one and with four workers, and on systems
//! that `StdRuntimeSetup` starts on threads of their own. No caller drives a system, and no
//! task of a runtime does. A build without the feature `tokio` replays the latter alone.
//!
//! Every compared value is noted by the actors, the asks and the callbacks themselves.

mod support {
  mod replay_trail;
  mod unattended_system;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use unattended_system::{Ender, Home, Subject, UnattendedSystem, Work, Workers};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{
  differences_after, Compared, Differences, Ender, Fields, Home, Subject, Trail, UnattendedSystem, Work, Workers,
};

const SPEC: &str = "../kernel/specs/boundary/unattended_progress_boundary.qnt";
const MODEL: &str = "unattended_progress_boundary";
/// The random walks of the replay, and the steps of each.
const WALKS: (usize, usize) = (100, 10);

#[derive(Debug, Clone, Default, Deserialize)]
struct Observed {
  seen: Work,
  ran: Vec<i64>,
  stopped: i64,
  completed: bool,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("started", self.seen.started.to_string()),
      ("handled", self.seen.handled.to_string()),
      ("receiveTimeouts", self.seen.receive_timeouts.to_string()),
      ("askTimeouts", self.seen.ask_timeouts.to_string()),
      ("ran", format!("{:?}", self.ran)),
      ("stopped", self.stopped.to_string()),
      ("completed", self.completed.to_string()),
    ]
  }
}

/// The actions that a replay has taken on each runtime.
type Covered = BTreeSet<(Workers, String)>;

struct UnattendedDriver {
  subject: Subject,
  system: Option<UnattendedSystem>,
  workers: Workers,
  ended: bool,
  trail: Rc<RefCell<Trail>>,
  covered: Rc<RefCell<Covered>>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for UnattendedDriver {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      (self.system, self.ended) = (None, false);
      return Ok(());
    }
    if action == "start" {
      self.workers = pick(step, "workers")?;
      self.system = Some(UnattendedSystem::start(self.subject, self.workers));
    } else {
      let system = self.system.as_mut().expect("the walk has started a system");
      match action {
        | "tell" => system.tell(pick(step, "hops")?),
        | "armReceiveTimeout" => system.arm_receive_timeout(),
        | "askSilentActor" => system.ask_silent_actor(),
        | "register" => system.register(),
        | "awaitWork"
        | "mutantMessagesWaitForACaller"
        | "mutantReceiveTimeoutsWaitForACaller"
        | "mutantAskTimeoutsWaitForACaller" => system.await_work(),
        | "terminate" => system.terminate(pick::<Ender>(step, "ender")?),
        | "awaitEnd" | "mutantEndWaitsForACaller" | "mutantCallbacksInOrder" => {
          system.await_end();
          self.ended = true;
        },
        | "rest" => {},
        | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
      }
    }
    self.covered.borrow_mut().insert((self.workers, action.to_string()));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for UnattendedDriver {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<UnattendedDriver> for Compared<Observed> {
  fn from_driver(driver: &UnattendedDriver) -> QuintResult<Self> {
    let observed = match &driver.system {
      | None => Observed::default(),
      // Until somebody waits for the end, the end may or may not have come.
      | Some(system) if !driver.ended => Observed { seen: system.seen.clone(), ..Observed::default() },
      | Some(system) => Observed {
        seen: system.seen.clone(),
        ran: system.ran(),
        stopped: system.stopped(),
        completed: TerminationFuture::is_completed(system.end()),
      },
    };
    Ok(Self::observed(observed, &driver.trail))
  }
}

/// Replays walks that take the steps of the action `step` on systems of `subject`, and
/// returns where they part, with the actions that were taken on each runtime.
fn replay(mode: ReplayMode, subject: Subject, step: &str) -> (Differences, Covered) {
  let (trail, covered) = (Rc::default(), Rc::default());
  let driver = UnattendedDriver {
    subject,
    system: None,
    workers: Workers::CurrentThread,
    ended: false,
    trail: Rc::clone(&trail),
    covered: Rc::clone(&covered),
  };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3601".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  let covered = covered.borrow().clone();
  (differences, covered)
}

fn follows_the_model(mode: ReplayMode, subject: Subject) {
  let (differences, covered) = replay(mode, subject, "step");
  assert_eq!(differences, Differences::new(), "nobody drives the systems of {subject:?}, and they do all their work");
  for workers in [Workers::CurrentThread, Workers::OneWorker, Workers::FourWorkers] {
    for action in ["tell", "armReceiveTimeout", "askSilentActor", "register", "awaitWork", "terminate", "awaitEnd"] {
      assert!(covered.contains(&(workers, action.to_string())), "no walk takes {action} on {workers:?}");
    }
  }
}

fn rejects_each_mutant(mode: ReplayMode, subject: Subject) {
  let replay = |mutant: &str| replay(mode, subject, &format!("mutantStep{mutant}")).0;

  for (mutant, found) in
    [("EndWaitsForACaller", ("completed", "false", "true")), ("CallbacksInOrder", ("ran", "[1, 2]", "[2, 1]"))]
  {
    assert_eq!(replay(mutant), differences_after(&format!("mutant{mutant}"), &[found]), "walks with mutant{mutant}");
  }

  // How much work the model leaves undone depends on the walk.
  for (mutant, field) in [
    ("MessagesWaitForACaller", "handled"),
    ("ReceiveTimeoutsWaitForACaller", "receiveTimeouts"),
    ("AskTimeoutsWaitForACaller", "askTimeouts"),
  ] {
    let differences = replay(mutant);
    let action = format!("mutant{mutant}");
    assert!(!differences.is_empty(), "no walk with {action} leaves work undone");
    for (parting, fields) in &differences {
      assert_eq!(*parting, action, "walks with {action}");
      let count = |text: &str| text.parse::<i64>().expect("a count");
      let [(found, model, system)] = fields.iter().collect::<Vec<_>>()[..] else {
        panic!("{action} leaves only its own work undone, not {fields:?}");
      };
      assert_eq!(*found, field, "{action} leaves only its own work undone");
      assert!(count(model) < count(system), "{action}: the system does the work, {system} and not {model}");
    }
  }
}

/// The boundary of the test differs from one that keeps the model in the answer of
/// `runs_default_dispatcher` alone.
fn rejects_a_default_dispatcher_that_waits_for_a_caller(mode: ReplayMode, home: Home) {
  follows_the_model(mode, Subject::RunsDefaultDispatcher(home, true));

  let (differences, _) = replay(mode, Subject::RunsDefaultDispatcher(home, false), "step");
  for (action, _) in &differences {
    assert_eq!(action, "awaitWork", "the first wait misses its work: {differences:?}");
  }
  let handled: Vec<_> =
    differences.iter().flat_map(|(_, fields)| fields).filter(|(field, ..)| *field == "handled").collect();
  assert!(!handled.is_empty(), "a walk sends messages");
  for (_, model, system) in handled {
    assert_eq!(system, "0", "no message is handled where the model has {model}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unattended_progress_matches_quint_spec() {
  for &home in Home::ALL {
    follows_the_model(mode(), Subject::Product(home));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unattended_progress_rejects_each_mutant() {
  for &home in Home::ALL {
    rejects_each_mutant(mode(), Subject::Product(home));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unattended_progress_rejects_a_default_dispatcher_that_waits_for_a_caller() {
  for &home in Home::ALL {
    rejects_a_default_dispatcher_that_waits_for_a_caller(mode(), home);
  }
}

#[test]
fn unattended_progress_matches_the_cached_walks() {
  for &home in Home::ALL {
    follows_the_model(ReplayMode::Cache, Subject::Product(home));
  }
}

#[test]
fn unattended_progress_rejects_the_cached_mutants() {
  for &home in Home::ALL {
    rejects_each_mutant(ReplayMode::Cache, Subject::Product(home));
  }
}

#[test]
fn unattended_progress_rejects_a_waiting_default_dispatcher_on_the_cached_walks() {
  for &home in Home::ALL {
    rejects_a_default_dispatcher_that_waits_for_a_caller(ReplayMode::Cache, home);
  }
}
