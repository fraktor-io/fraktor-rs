// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `restart_stash_impl.qnt` on the actor of `restart_stash_mbt_test`: the events of one turn
//! must come in the order of the model, each at the step that causes it.
//!
//! Nobody can stop the actor inside a turn. So `tell` and `startAgain` let it take the whole turn, and
//! the steps after them show its events one by one. A step without an event of its own shows nothing:
//! what it did shows in the next event. An event that the model does not have comes too early at a later
//! step, or is left over when the next turn begins or when the actor rests.

use std::io;

use fraktor_actor_typed_kernel::behavior::SupervisorStrategy;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};

use crate::{
  restart_stash_actor::{VirtualRun, BACKOFF},
  restart_stash_mbt_test::{pick, Observed},
  walks::{Divergence, Recorder, Walks, SEED},
};

const SPEC: &str = "../../actor-typed/kernel/specs/impl/restart_stash_impl.qnt";
const SAMPLES: usize = 60;
const STEPS: usize = 16;

/// A walk, and how much of what the actor did it has shown so far.
struct Shown {
  run: VirtualRun,
  events: usize,
  /// Whether the message of this turn has shown that a behavior took it.
  is_taken: bool,
}

impl Shown {
  fn start() -> Self {
    let strategy = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0);
    Self { run: VirtualRun::start(strategy.into()), events: 1, is_taken: false }
  }

  /// Shows the next event, if the actor has caused one more.
  fn show_next(&mut self) {
    self.events = self.run.events().len().min(self.events + 1);
  }

  /// Shows every event. The model has none left before a turn begins.
  fn show_the_rest(&mut self) {
    self.events = self.run.events().len();
  }

  /// Shows that a behavior took the message, at the first unstash of it.
  fn show_taken(&mut self) {
    if !self.is_taken {
      self.is_taken = true;
      self.show_next();
    }
  }
}

#[derive(Default)]
struct RestartStashSteps(Option<Shown>);

impl ReplayDriver for RestartStashSteps {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      // The last walk's system ends before the next one starts.
      self.0 = None;
      self.0 = Some(Shown::start());
      return Ok(());
    }
    let shown = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match action {
      | "tell" => {
        shown.show_the_rest();
        shown.is_taken = false;
        shown.run.tell(pick(step, "kind")?);
      },
      | "startAgain" => {
        shown.show_the_rest();
        shown.run.restart(pick(step, "begin")?);
        shown.show_next();
      },
      | "handOut" => shown.is_taken = false,
      | "unstash" => shown.show_taken(),
      | "interpret"
      | "supervise"
      | "guard"
      | "postStop"
      | "discard"
      | "end"
      | "mutantSignalItself"
      | "mutantPreRestartFromOutside"
      | "mutantPostStopFromOutside"
      | "mutantGuardMissesTheUnstash"
      | "mutantMatchEveryLayer" => shown.show_next(),
      | "finishHandOut"
      | "failInside"
      | "leaveUnstash"
      | "replaceFailure"
      | "unstashAgain"
      | "pickFailure"
      | "logCleanupFailure"
      | "passOn"
      | "takeLayerOff"
      | "finishDiscard"
      | "mutantInstallInnermost"
      | "mutantInstallTheReplaced"
      | "mutantPickTheOther"
      | "mutantLeaveWithoutLayer"
      | "mutantDropStash" => {},
      | "rest" => shown.show_the_rest(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RestartStashSteps {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<RestartStashSteps> for Observed {
  fn from_driver(driver: &RestartStashSteps) -> Result<Self> {
    let shown = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(shown.run.events().into_iter().take(shown.events).collect())
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(step: &str) -> Walks {
  let (recorder, walks) = Recorder::over(RestartStashSteps::default());
  let config = Config {
    test_name: format!("restart_stash_impl {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_impl_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.differences);
  let expected = [
    "init",
    "tell",
    "startAgain",
    "handOut",
    "finishHandOut",
    "interpret",
    "unstash",
    "failInside",
    "leaveUnstash",
    "guard",
    "replaceFailure",
    "unstashAgain",
    "pickFailure",
    "supervise",
    "logCleanupFailure",
    "passOn",
    "takeLayerOff",
    "postStop",
    "discard",
    "finishDiscard",
    "end",
    "rest",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_impl_rejects_each_mutant() {
  // The broken action, the step at which it shows, and the fields that differ there.
  let expected: [(&str, &str, &[&str]); 10] = [
    // Only the supervisor of the model signals twice.
    ("SignalItself", "mutantSignalItself", &["signals"]),
    // Only the interceptor of the model sees the signal (#3994).
    ("PreRestartFromOutside", "mutantPreRestartFromOutside", &["signals"]),
    ("PostStopFromOutside", "mutantPostStopFromOutside", &["signals"]),
    // The model restarts the behavior, and the actor stops.
    ("MatchEveryLayer", "mutantMatchEveryLayer", &["signals"]),
    // The model sends `PostStop` to the behavior of the innermost unstash.
    ("InstallInnermost", "postStop", &["signals"]),
    // The guard of the model signals the behavior that the outer unstash runs (#4063).
    ("GuardMissesTheUnstash", "mutantGuardMissesTheUnstash", &["signals"]),
    // The model sends `PostStop` to a behavior whose failure is gone (#4063).
    ("InstallTheReplaced", "postStop", &["signals"]),
    // The model goes on with the behavior of the failure that was not handed on (#4063).
    ("PickTheOther", "supervise", &["signals"]),
    // The model misses a layer, so its supervisor signals another behavior or handles what is hidden.
    ("LeaveWithoutLayer", "supervise", &["signals"]),
    // The model ends where the actor still has a message for the dead letters.
    ("DropStash", "end", &["dead", "stopped"]),
  ];
  for (mutant, step, fields) in expected {
    let found = replay(&format!("mutantStep{mutant}")).divergences;
    let way: Divergence = (step.to_owned(), fields.iter().map(|&field| field.to_owned()).collect());
    assert_eq!(found, [way].into(), "`{mutant}` differs where its broken step shows");
  }
}
