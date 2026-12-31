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

//! The `quint-connect` driver of a contract whose record `seen` names what the users of a stage see.

use std::fmt::Debug;

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

/// The production code under a contract, started anew for each run.
pub(crate) trait Bench {
  type Seen: DeserializeOwned + Serialize + Debug + PartialEq;

  /// Takes the step `action`. The first step of a run, `Begin`, is not passed on.
  fn apply(&mut self, action: &str, step: &dyn StepView);

  fn seen(&self) -> Self::Seen;
}

/// The record `seen`, on the side of the spec and on the one of the implementation.
#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(transparent)]
pub(crate) struct Shown<S>(S);

pub(crate) struct Replayed<B>(pub(crate) B);

impl<B: Bench> ReplayDriver for Replayed<B> {
  type State = Shown<B::Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() != "Begin" {
      self.0.apply(step.action_taken(), step);
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Shown(self.0.seen()))
  }
}

impl<B: Bench> Driver for Replayed<B> {
  type State = Shown<B::Seen>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl<S: DeserializeOwned + Debug + PartialEq, B: Bench<Seen = S>> State<Replayed<B>> for Shown<S> {
  fn from_driver(driver: &Replayed<B>) -> Result<Self> {
    Ok(Self(driver.0.seen()))
  }
}
