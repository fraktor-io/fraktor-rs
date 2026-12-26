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

//! Replays `persistence_typed_four_phase_contract.qnt` against entities, plugin actors and the recovery
//! permitter that run on the threads of the default dispatcher, with a real clock. Nobody drives the
//! system, so a forgotten wake-up stops a replay. The runs with a recovery timeout stay with the replay
//! that moves the clock itself.

use std::{cell::RefCell, fmt, rc::Rc, result::Result as StdResult, time::Duration};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{ser::Error, Deserialize, Deserializer, Serialize, Serializer};

use crate::{
  four_phase_host::{Host, PATIENCE},
  four_phase_mbt_test::{catches_teardown_error_in_running, FourPhaseWorld, Observed, SPEC},
  mbt_support_test::{assert_rejects_mutants, replay_mbt, ReplayDriver},
};

/// Longer than any replay may wait, so that no recovery times out.
const NO_RECOVERY_TIMEOUT: Duration = Duration::from_secs(3600);

/// The state of the model, or the world, which is observed again each time it is serialized.
enum Live {
  Model(Box<Observed>),
  World(Rc<RefCell<FourPhaseWorld>>),
}

impl Live {
  fn observe(&self) -> Result<serde_json::Value> {
    Ok(match self {
      | Self::Model(observed) => serde_json::to_value(observed)?,
      | Self::World(world) => serde_json::to_value(world.borrow().observe_state()?)?,
    })
  }
}

impl PartialEq for Live {
  fn eq(&self, other: &Self) -> bool {
    self.observe().expect("observe") == other.observe().expect("observe")
  }
}

impl fmt::Debug for Live {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{:?}", self.observe())
  }
}

impl Serialize for Live {
  fn serialize<S: Serializer>(&self, serializer: S) -> StdResult<S::Ok, S::Error> {
    self.observe().map_err(S::Error::custom)?.serialize(serializer)
  }
}

impl<'de> Deserialize<'de> for Live {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
    Observed::deserialize(deserializer).map(|observed| Self::Model(Box::new(observed)))
  }
}

struct Pooled(Rc<RefCell<FourPhaseWorld>>);

impl Pooled {
  fn start() -> Self {
    Self(Rc::new(RefCell::new(FourPhaseWorld::on(Host::threads, NO_RECOVERY_TIMEOUT))))
  }
}

impl ReplayDriver for Pooled {
  const PATIENCE: Option<Duration> = Some(PATIENCE);
}

impl ItfReplayDriver for Pooled {
  type State = Live;

  fn config() -> ReplayConfig {
    <FourPhaseWorld as ItfReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    assert_ne!(step.action_taken(), "RecoveryTimeout", "nobody moves the clock of this system");
    ItfReplayDriver::step(&mut *self.0.borrow_mut(), step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Live::World(Rc::clone(&self.0)))
  }
}

impl Driver for Pooled {
  type State = Live;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl State<Pooled> for Live {
  fn from_driver(driver: &Pooled) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn four_phase_on_threads_replays_runs() {
  let runs = [
    ("permitQueueAndTransferTest", 7),
    ("backoffPreservesStashAndRejectStopsTest", 12),
    ("runningTeardownErrorPropagatesTest", 11),
    ("firstStoppedTeardownErrorPropagatesTest", 8),
    ("firstFailedTeardownErrorPropagatesTest", 8),
  ];
  replay_mbt(SPEC, &runs, Pooled::start);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn four_phase_on_threads_rejects_broken_trace() {
  assert_rejects_mutants(SPEC, &[catches_teardown_error_in_running()], Pooled::start);
}
