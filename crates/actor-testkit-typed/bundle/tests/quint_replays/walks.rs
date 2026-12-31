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

//! Replays every random walk of a spec, also after one has diverged.
//!
//! `quint-connect` reads the walks in the order of the file system and stops at
//! the first divergence, so a verdict on that one alone would depend on the
//! machine.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, result};

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub(crate) const SAMPLES: usize = 400;
pub(crate) const SEED: &str = "0x2065";

/// An action, and the fields of the observed state that differ after it.
pub(crate) type Divergence = (String, Vec<String>);

/// An action, and a field that differs after it, with its value in the model and in the system.
pub(crate) type Difference = (String, String, String, String);

/// What the walks of one replay did.
#[derive(Debug, Default)]
pub(crate) struct Walks {
  /// The actions taken before any divergence.
  pub(crate) actions: BTreeSet<String>,
  /// The first divergence of each walk that has one.
  pub(crate) divergences: BTreeSet<Divergence>,
  /// The fields of these divergences, with the values that differ.
  pub(crate) differences: BTreeSet<Difference>,
  current: String,
  diverged: bool,
}

/// The walks of a replay whose runner has consumed the driver.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedWalks(Rc<RefCell<Walks>>);

impl SharedWalks {
  /// The walks, once the runner has returned `outcome`.
  pub(crate) fn finish(self, outcome: Result) -> Walks {
    let walks = self.0.take();
    if let Err(error) = outcome {
      panic!("the replay stopped at `{}`: {error:#}", walks.current);
    }
    walks
  }
}

/// Runs `D` and records the first divergence of each walk.
pub(crate) struct Recorder<D> {
  driver: D,
  walks: SharedWalks,
}

impl<D> Recorder<D> {
  pub(crate) fn over(driver: D) -> (Self, SharedWalks) {
    let walks = SharedWalks::default();
    (Self { driver, walks: walks.clone() }, walks)
  }
}

#[derive(Debug)]
pub(crate) struct Recorded<S> {
  state: S,
  walks: Option<SharedWalks>,
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for Recorded<S> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> result::Result<Self, De::Error> {
    S::deserialize(deserializer).map(|state| Self { state, walks: None })
  }
}

impl<S: PartialEq + Serialize> PartialEq for Recorded<S> {
  /// Records a difference and reports agreement, so that the runner goes on.
  fn eq(&self, other: &Self) -> bool {
    let walks = self.walks.as_ref().or(other.walks.as_ref()).expect("one side is the implementation");
    let mut walks = walks.0.borrow_mut();
    if !walks.diverged && self.state != other.state {
      let action = walks.current.clone();
      let (model, system) =
        if self.walks.is_none() { (&self.state, &other.state) } else { (&other.state, &self.state) };
      let fields = differing_fields(model, system);
      walks.divergences.insert((action.clone(), fields.iter().map(|(name, ..)| name.clone()).collect()));
      walks.differences.extend(fields.into_iter().map(|(name, model, system)| (action.clone(), name, model, system)));
      walks.diverged = true;
    }
    true
  }
}

impl<D> State<Recorder<D>> for Recorded<D::State>
where
  D: Driver,
  D::State: State<D> + Serialize,
{
  fn from_driver(recorder: &Recorder<D>) -> Result<Self> {
    Ok(Self { state: D::State::from_driver(&recorder.driver)?, walks: Some(recorder.walks.clone()) })
  }
}

impl<D> ReplayDriver for Recorder<D>
where
  D: ReplayDriver,
  D::State: Serialize,
{
  type State = Recorded<D::State>;

  fn config() -> ReplayConfig {
    D::config()
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut walks = self.walks.0.borrow_mut();
    // Only the first action of a walk is an `init` / `Init`.
    walks.diverged &= !(action == "Init" || action.starts_with("init"));
    if walks.diverged {
      return Ok(());
    }
    walks.actions.insert(action.to_owned());
    walks.current.clear();
    walks.current.push_str(action);
    drop(walks);
    self.driver.step(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Recorded { state: self.driver.observe_state()?, walks: Some(self.walks.clone()) })
  }
}

impl<D> Driver for Recorder<D>
where
  D: Driver,
  D::State: State<D> + Serialize,
{
  type State = Recorded<D::State>;

  fn config() -> Config {
    D::config()
  }

  fn step(&mut self, step: &Step) -> Result {
    let mut walks = self.walks.0.borrow_mut();
    // Only the first action of a walk is an `init` / `Init`.
    walks.diverged &= !(step.action_taken == "Init" || step.action_taken.starts_with("init"));
    if walks.diverged {
      return Ok(());
    }
    walks.actions.insert(step.action_taken.clone());
    walks.current.clone_from(&step.action_taken);
    drop(walks);
    self.driver.step(step)
  }
}

/// The fields that differ, each with its value in `model` and in `system`.
fn differing_fields<S: Serialize>(model: &S, system: &S) -> Vec<(String, String, String)> {
  let fields = |state: &S| match serde_json::to_value(state).expect("an observed state is plain data") {
    | Value::Object(fields) => fields,
    | other => panic!("an observed state is a record, got {other}"),
  };
  let system = fields(system);
  let value_in_system = |name: &str| system.get(name).cloned().unwrap_or_default();
  fields(model)
    .into_iter()
    .map(|(name, value)| (value_in_system(&name), name, value))
    .filter(|(found, _, value)| found != value)
    .map(|(found, name, value)| (name, value.to_string(), found.to_string()))
    .collect()
}
