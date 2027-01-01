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

//! Finds the first difference of each trace of a broken model.

use std::{cell::RefCell, fmt, mem, rc::Rc, result};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

/// The first difference of each trace. `quint-connect` reads the traces in the
/// order of the file system, so one that stops at the first of them alone
/// would answer differently from one machine to the next.
struct Watch<S> {
  /// The step that the replay takes, and its context.
  action: String,
  context: String,
  diverged: bool,
  found: Vec<Difference<S>>,
}

/// The first step after which a trace of the model and the real code differ.
#[derive(Debug)]
pub(crate) struct Difference<S> {
  action: String,
  pub(crate) context: String,
  pub(crate) model: S,
  pub(crate) rust: S,
}

impl<S: Clone + PartialEq> Difference<S> {
  pub(crate) fn is_after(&self, actions: &[&str]) -> bool {
    actions.contains(&self.action.as_str())
  }

  /// Returns whether `change` turns the state of the model into the one of
  /// the real code, so that they differ in nothing else.
  pub(crate) fn is_only(&self, change: impl FnOnce(&mut S)) -> bool {
    let mut expected = self.model.clone();
    change(&mut expected);
    expected == self.rust
  }
}

pub(crate) struct WatchedState<S> {
  state: S,
  watch: Option<Rc<RefCell<Watch<S>>>>,
}

impl<S: fmt::Debug> fmt::Debug for WatchedState<S> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.state.fmt(formatter)
  }
}

impl<S: Clone + PartialEq> PartialEq for WatchedState<S> {
  /// Notes a difference and answers that there is none, so that the replay
  /// reaches every trace.
  fn eq(&self, other: &Self) -> bool {
    let (model, rust, watch) = match (&self.watch, &other.watch) {
      | (Some(watch), _) => (&other.state, &self.state, watch),
      | (None, Some(watch)) => (&self.state, &other.state, watch),
      | (None, None) => return self.state == other.state,
    };
    let mut watch = watch.borrow_mut();
    if !watch.diverged && model != rust {
      watch.diverged = true;
      let (action, context) = (watch.action.clone(), watch.context.clone());
      watch.found.push(Difference { action, context, model: model.clone(), rust: rust.clone() });
    }
    true
  }
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for WatchedState<S> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Ok(Self { state: S::deserialize(deserializer)?, watch: None })
  }
}

pub(crate) struct WatchedDriver<D: Driver> {
  driver: D,
  watch: Rc<RefCell<Watch<D::State>>>,
}

impl<D: Driver> WatchedDriver<D> {
  /// Returns the driver that notes the differences, and what takes them out
  /// after the replay.
  pub(crate) fn new(driver: D) -> (Self, impl FnOnce() -> Vec<Difference<D::State>>) {
    let watch = Watch { action: String::new(), context: String::new(), diverged: false, found: Vec::new() };
    let watch = Rc::new(RefCell::new(watch));
    let found = Rc::clone(&watch);
    (Self { driver, watch }, move || mem::take(&mut found.borrow_mut().found))
  }
}

impl<D: Driver> State<WatchedDriver<D>> for WatchedState<D::State>
where
  D::State: Clone,
{
  fn from_driver(watched: &WatchedDriver<D>) -> Result<Self> {
    Ok(Self { state: D::State::from_driver(&watched.driver)?, watch: Some(Rc::clone(&watched.watch)) })
  }
}

impl<D> ReplayDriver for WatchedDriver<D>
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Clone,
{
  type State = WatchedState<<D as Driver>::State>;

  fn config() -> ReplayConfig {
    <D as ReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    {
      let mut watch = self.watch.borrow_mut();
      watch.diverged &= !step.action_taken().starts_with("init");
      if !watch.diverged {
        watch.action.clear();
        watch.action.push_str(step.action_taken());
        watch.context = step.nondet_pick("c").map_or_else(|| Ok(String::new()), |c| String::deserialize(c.clone()))?;
      }
    }
    // After a difference, the rest of the trace says nothing more.
    if self.watch.borrow().diverged {
      Ok(())
    } else {
      ReplayDriver::step(&mut self.driver, step)
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(WatchedState { state: self.driver.observe_state()?, watch: Some(Rc::clone(&self.watch)) })
  }
}

impl<D: Driver> Driver for WatchedDriver<D>
where
  D::State: Clone,
{
  type State = WatchedState<D::State>;

  fn config() -> Config {
    <D as Driver>::config()
  }

  fn step(&mut self, step: &Step) -> Result {
    {
      let mut watch = self.watch.borrow_mut();
      watch.diverged &= !step.action_taken.starts_with("init");
      if !watch.diverged {
        watch.action.clone_from(&step.action_taken);
        watch.context =
          step.nondet_picks.get("c").map_or_else(|| Ok(String::new()), |c| String::deserialize(c.clone()))?;
      }
    }
    // After a difference, the rest of the trace says nothing more.
    if self.watch.borrow().diverged {
      Ok(())
    } else {
      self.driver.step(step)
    }
  }
}
