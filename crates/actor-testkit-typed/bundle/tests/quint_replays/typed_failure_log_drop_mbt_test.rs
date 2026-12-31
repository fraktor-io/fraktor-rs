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

//! Replays crates/actor-typed/kernel/specs/boundary/typed_failure_log_drop_boundary.qnt on the
//! system of a real `ActorTestKit` (#3944): an actor fails at each place where the typed kernel
//! logs a failure, and what is seen of it must follow the model whichever logger the system has, and
//! whether the logger or the drop of the failure panics.

use std::{cell::RefCell, collections::BTreeSet, io, rc::Rc, time::Duration};

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, SupervisorStrategy};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use crate::{
  failure_log_scene::{Drops, Faults, Logger, Observed, Scene},
  walks::{Recorder, Walks},
};

const SPEC: &str = "../../actor-typed/kernel/specs/boundary/typed_failure_log_drop_boundary.qnt";
const MAIN: &str = "typed_failure_log_drop_boundary";
const SEED: &str = "0x3944";
const STEPS: usize = 3;
/// Enough walks for every site with every logger and every pair of faults.
const SAMPLES: usize = 1500;
const SAMPLES_OF_MUTANTS: usize = 40;

/// Longer than any test, for a limit or a backoff that must not end.
const LONG: Duration = Duration::from_secs(3600);

/// Where the failure is logged, as the model names it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Site {
  Resumes,
  Stops,
  Restarts,
  /// A backoff supervisor that may restart no more.
  GivesUp,
  /// The first `setup` fails, and the supervisor starts the behavior again.
  FirstStart,
  /// The `setup` after a restart fails.
  LaterStart,
  /// The behavior fails as it handles `PreRestart`.
  PreRestart,
  /// The `setup` after a restart fails in an unstash, and its behavior fails at `PreRestart`.
  PreRestartOfStart,
  /// The behavior logs a failure without a supervisor.
  LogsItself,
}

impl Site {
  pub(crate) const ALL: [Self; 9] = [
    Self::Resumes,
    Self::Stops,
    Self::Restarts,
    Self::GivesUp,
    Self::FirstStart,
    Self::LaterStart,
    Self::PreRestart,
    Self::PreRestartOfStart,
    Self::LogsItself,
  ];

  /// Puts the supervisor of the typed kernel that logs the failure here, if it `logs` at all, around
  /// `behavior`.
  pub(crate) fn supervise<T: Send + 'static>(self, behavior: Behavior<T>, logs: bool) -> Behavior<T> {
    let strategy = match self {
      | Self::LogsItself => return behavior,
      | Self::Resumes => SupervisorStrategy::resume(),
      | Self::Stops => SupervisorStrategy::stop(),
      | Self::Restarts | Self::PreRestart => SupervisorStrategy::restart().into(),
      | Self::GivesUp => SupervisorStrategy::restart_with_backoff(LONG, LONG, 0.0).with_max_restarts(0).into(),
      | Self::FirstStart | Self::LaterStart | Self::PreRestartOfStart => {
        SupervisorStrategy::restart().with_limit(5, LONG).into()
      },
    };
    Behaviors::supervise(behavior).on_failure_any(strategy.with_logging_enabled(logs))
  }

  /// Returns whether a message makes the running behavior fail where its failure is logged.
  pub(crate) const fn is_at_message(self) -> bool {
    matches!(self, Self::Resumes | Self::Stops | Self::Restarts | Self::GivesUp)
  }
}

/// A site and a logger, with whether the logger panics and what the drop does.
type Case = (Site, Logger, bool, Drops);

struct FailureLog {
  scene: Option<Scene>,
  cases: Rc<RefCell<BTreeSet<Case>>>,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for FailureLog {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.scene = Some(Scene::new(Logger::StandardOut));
      return Ok(());
    }
    if matches!(step.action_taken(), "spawn" | "spawnWith") {
      // The system gets its logger as it starts, so the picked one needs a system of its own.
      self.scene = Some(Scene::new(pick(step, "logger")?));
    }
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match step.action_taken() {
      | "spawn" | "spawnWith" => {
        let (site, logger_panics, drops) = (pick(step, "site")?, pick(step, "loggerPanics")?, pick(step, "drops")?);
        self.cases.borrow_mut().insert((site, pick(step, "logger")?, logger_panics, drops));
        scene.spawn(site, Faults { logger_panics, drops });
      },
      | "failAtMessage"
      | "mutantBothPanicsAbort"
      | "mutantTwoFailuresAbort"
      | "mutantLoggerActorEndsSystem"
      | "mutantFailureGoesAsAWhole"
      | "mutantRestartsGoAsAWhole"
      | "mutantDropFailsActor"
      | "mutantLoggerPanicIsSwallowed"
      | "mutantFailureLeaks" => scene.fail(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for FailureLog {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<FailureLog> for Observed {
  fn from_driver(driver: &FailureLog) -> Result<Self> {
    let scene = driver.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(scene.observe())
  }
}

/// Replays the walks of the action `step` of the spec, and returns the cases that they took.
fn replay(mode: ReplayMode, step: &str, samples: usize) -> (Walks, BTreeSet<Case>) {
  let cases = Rc::default();
  let (recorder, walks) = Recorder::over(FailureLog { scene: None, cases: Rc::clone(&cases) });
  let config = Config {
    test_name: format!("{MAIN}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder),
    | ReplayMode::Live => run_test(recorder, config),
  };
  (walks.finish(outcome), cases.take())
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (walks, cases) = replay(mode, "step", SAMPLES);
  assert!(walks.divergences.is_empty(), "the actor differs from the model after {:?}", walks.divergences);
  let places = Site::ALL.into_iter().flat_map(|site| Logger::ALL.map(|logger| (site, logger)));
  let failures = places.flat_map(|(site, logger)| Drops::at(site).into_iter().map(move |drops| (site, logger, drops)));
  let every = failures.flat_map(|(site, logger, drops)| [false, true].map(|panics| (site, logger, panics, drops)));
  assert_eq!(cases, every.collect(), "the walks take every site with every logger and every pair of faults");
}

/// A field that differs, with its value in the model and in the system.
type Values = (&'static str, &'static str, &'static str);

/// Each mutant with the fields that differ after it. The two states agree in every other field.
const MUTANTS: [(&str, &[Values]); 8] = [
  ("BothPanicsAbort", &[("othersRun", "false", "true")]),
  ("TwoFailuresAbort", &[("othersRun", "false", "true")]),
  ("LoggerActorEndsSystem", &[("othersRun", "false", "true")]),
  ("FailureGoesAsAWhole", &[("othersRun", "false", "true")]),
  ("RestartsGoAsAWhole", &[("othersRun", "false", "true")]),
  ("DropFailsActor", &[("life", r#"{"tag":"Stopped"}"#, r#"{"tag":"Running"}"#)]),
  ("LoggerPanicIsSwallowed", &[("life", r#"{"tag":"Running"}"#, r#"{"tag":"Stopped"}"#), ("loggerFailures", "0", "1")]),
  // One, two or three failures are raised at a site, and the model leaks one of them.
  ("FailureLeaks", &[("dropped", "0", "1"), ("dropped", "1", "2"), ("dropped", "2", "3")]),
];

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, expected) in MUTANTS {
    let (walks, _) = replay(mode, &format!("mutantStep{mutant}"), SAMPLES_OF_MUTANTS);
    let action = format!("mutant{mutant}");
    let differences = expected
      .iter()
      .map(|(field, model, system)| (action.clone(), field.to_string(), model.to_string(), system.to_string()));
    assert_eq!(walks.differences, differences.collect(), "the values in the model and in the system after {action}");
    let fields: BTreeSet<_> = expected.iter().map(|(field, ..)| field.to_string()).collect();
    let divergence = (action, fields.into_iter().collect());
    assert_eq!(walks.divergences, [divergence].into(), "every walk differs at the mutant alone, in all of its fields");
  }
}

#[test]
fn typed_failure_log_drop_matches_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn typed_failure_log_drop_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_failure_log_drop_matches_quint_spec() {
  assert_matches_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_failure_log_drop_rejects_each_mutant() {
  assert_rejects_each_mutant(from_env());
}
