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

//! Replays every walk of a mutant, also after one of them has diverged.

use std::{cell::RefCell, io, rc::Rc};

use fraktor_testkit_itf::replay::{ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;
use serde_json::Value;

use super::quint_replay::{drive, ComparedState, Log, ReplayDriver, Replayed};

/// The log and the outcome of one walk, as if it had been replayed alone.
pub(crate) type JudgedWalk = (Log, ReplayResult<()>);

/// The walks replayed so far, which a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub(crate) struct JudgedWalks(Rc<RefCell<Vec<JudgedWalk>>>);

impl JudgedWalks {
  /// All walks, in the order of the replay. The runner must have reached the end of the last one.
  pub(crate) fn finish(self, outcome: ReplayResult<()>) -> Vec<JudgedWalk> {
    let walks = self.0.take();
    if let Err(error) = outcome {
      panic!("the replay stopped in walk {}: {error:#}", walks.len());
    }
    walks
  }

  fn has_diverged(&self) -> bool {
    self.0.borrow().last().is_some_and(|(_, outcome)| outcome.is_err())
  }
}

/// Gives each walk a target and a log of its own. Once a walk has diverged, the rest of it says nothing more, so the
/// target does not take it.
pub(crate) struct EveryWalk<T> {
  name: String,
  driver: Option<ReplayDriver<T>>,
  walks: JudgedWalks,
}

/// The driver that replays all walks called `name` on a `T`, and the walks to judge them with.
pub(crate) fn drive_every_walk<T: Replayed + Default>(name: &str) -> (EveryWalk<T>, JudgedWalks) {
  let walks = JudgedWalks::default();
  (EveryWalk { name: name.to_owned(), driver: None, walks: walks.clone() }, walks)
}

#[derive(Debug, Deserialize)]
#[serde(from = "Value")]
pub(crate) struct JudgedState {
  state: ComparedState,
  walks: Option<JudgedWalks>,
}

impl From<Value> for JudgedState {
  fn from(state: Value) -> Self {
    Self { state: state.into(), walks: None }
  }
}

impl PartialEq for JudgedState {
  /// Keeps the first difference as the outcome of the walk and reports agreement, so that the runner goes on.
  fn eq(&self, other: &Self) -> bool {
    let walks = self.walks.as_ref().or(other.walks.as_ref()).expect("one side is the code under test");
    if !walks.has_diverged() && self.state != other.state {
      let mut walks = walks.0.borrow_mut();
      let (_, outcome) = walks.last_mut().expect("a walk starts with `init`");
      *outcome = Err(io::Error::other("the states differ").into());
    }
    true
  }
}

impl<T: Replayed + Default> ItfReplayDriver for EveryWalk<T> {
  type State = JudgedState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    // Only the first action of a walk is `init`.
    if step.action_taken() == "init" {
      let mut walks = self.walks.0.borrow_mut();
      let (driver, log) = drive(&format!("{} walk {}", self.name, walks.len() + 1), T::default());
      walks.push((log, Ok(())));
      self.driver = Some(driver);
    }
    if self.walks.has_diverged() {
      return Ok(());
    }
    ItfReplayDriver::step(self.driver.as_mut().expect("a walk starts with `init`"), step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let state = self.driver.as_ref().expect("a walk starts with `init`").observe_state()?;
    Ok(JudgedState { state, walks: Some(self.walks.clone()) })
  }
}

impl<T: Replayed + Default> State<EveryWalk<T>> for JudgedState {
  fn from_driver(driver: &EveryWalk<T>) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl<T: Replayed + Default> Driver for EveryWalk<T> {
  type State = JudgedState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}
