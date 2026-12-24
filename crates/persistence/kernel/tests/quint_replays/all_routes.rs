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

//! One test subject for each route to a port, which must all answer every step the same.

use std::fmt::Debug;

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

/// The routes to a port. `all` builds each value from every value of every field, so a new field
/// does not compile until `all` covers it.
pub(crate) trait Routes: Copy + Debug + Sized {
  fn all() -> Vec<Self>;
}

pub(crate) trait Subject {
  type Route: Routes;
  type Output: Clone + Debug + DeserializeOwned + PartialEq + Serialize;

  fn call(&mut self, route: Self::Route, step: &dyn StepView) -> Self::Output;
}

/// Each route owns its subject with its own storage, so no route sees what another one wrote.
pub(crate) struct AllRoutes<S: Subject> {
  subjects: Vec<(S::Route, S)>,
  output: Option<S::Output>,
}

impl<S: Subject> AllRoutes<S> {
  pub(crate) fn new(subject: impl Fn(S::Route) -> S) -> Self {
    Self { subjects: S::Route::all().into_iter().map(|route| (route, subject(route))).collect(), output: None }
  }
}

impl<S: Subject> ReplayDriver for AllRoutes<S> {
  type State = Agreed<S::Output>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let answers: Vec<_> =
      self.subjects.iter_mut().map(|(route, subject)| (*route, subject.call(*route, step))).collect();
    let agreed = answers.windows(2).all(|pair| pair[0].1 == pair[1].1);
    assert!(agreed, "the routes disagree after {}: {answers:?}", step.action_taken());
    self.output = answers.into_iter().next().map(|(_, output)| output);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Agreed(self.output.clone().expect("a route answered a step")))
  }
}

impl<S: Subject> Driver for AllRoutes<S> {
  type State = Agreed<S::Output>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// The answer that every route gave.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(transparent)]
pub(crate) struct Agreed<O>(O);

impl<S: Subject> State<AllRoutes<S>> for Agreed<S::Output> {
  fn from_driver(driver: &AllRoutes<S>) -> Result<Self> {
    driver.observe_state()
  }
}
