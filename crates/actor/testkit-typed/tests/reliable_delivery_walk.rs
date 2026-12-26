// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays walks of a contract on a [`DeliveryPath`](super::reliable_delivery_path::DeliveryPath) and
//! records the first state that differs.

use std::{cell::RefCell, fmt::Debug, fs, io, path::Path, rc::Rc};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

/// One walk on the real controllers.
pub(super) trait Walk: Sized {
  type Observation: Clone + Debug + PartialEq + DeserializeOwned;

  fn begin() -> Self;

  /// Performs `action`. Returns false when the walk does not know it.
  fn perform(&mut self, action: &str) -> bool;

  fn observe(&self) -> Self::Observation;
}

/// The first step after which the model and the controllers differ.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Divergence<O> {
  pub(super) action: String,
  pub(super) model: O,
  pub(super) actual: O,
}

type Mismatch<O> = Rc<RefCell<Option<Divergence<O>>>>;

#[derive(Debug, Deserialize)]
#[serde(from = "O", bound = "O: DeserializeOwned")]
pub(super) struct Snapshot<O> {
  state: O,
  runtime: Option<(String, Mismatch<O>)>,
}

impl<O> From<O> for Snapshot<O> {
  fn from(state: O) -> Self {
    Self { state, runtime: None }
  }
}

impl<O: Clone + PartialEq> PartialEq for Snapshot<O> {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert_with(|| Divergence {
        action: action.clone(),
        model: model.state.clone(),
        actual: actual.state.clone(),
      });
    }
    false
  }
}

impl<W: Walk> State<WalkDriver<W>> for Snapshot<W::Observation> {
  fn from_driver(driver: &WalkDriver<W>) -> Result<Self> {
    let walk = driver.walk.as_ref().expect("init before state");
    Ok(Self { state: walk.observe(), runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))) })
  }
}

pub(super) struct WalkDriver<W: Walk> {
  walk: Option<W>,
  action: String,
  mismatch: Mismatch<W::Observation>,
}

impl<W: Walk> Default for WalkDriver<W> {
  fn default() -> Self {
    Self { walk: None, action: String::new(), mismatch: Mismatch::default() }
  }
}

impl<W: Walk> ReplayDriver for WalkDriver<W> {
  type State = Snapshot<W::Observation>;

  fn step(&mut self, step: &dyn StepView) -> Result {
    step.action_taken().clone_into(&mut self.action);
    if self.action == "init" {
      self.walk = Some(W::begin());
    } else if !self.walk.as_mut().expect("init before a step").perform(&self.action) {
      return Err(io::Error::other(format!("unexpected action {}", self.action)).into());
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl<W: Walk> Driver for WalkDriver<W> {
  type State = Snapshot<W::Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn cached() -> bool {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache
}

pub(super) fn replay<W: Walk>(config: Config<RunConfig>) -> Result {
  let driver = WalkDriver::<W>::default();
  if cached() {
    return ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver);
  }
  run_test(driver, config)
}

/// Replays the contract of `config` with `from` replaced by `to`, which must differ from the
/// controllers. The cached entry of it is `<contract>/mutant/<name>`.
pub(super) fn replay_mutant<W: Walk>(
  mut config: Config<RunConfig>,
  name: &str,
  from: &str,
  to: &str,
) -> Divergence<W::Observation> {
  let driver = WalkDriver::<W>::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if cached() {
    let contract = Path::new(&config.gen_config.spec).file_stem().expect("a contract").to_string_lossy();
    let entry = format!("{contract}/mutant/{name}");
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
  } else {
    let source = fs::read_to_string(&config.gen_config.spec).expect("read the contract");
    assert_eq!(source.matches(from).count(), 1, "mutant target `{from}`");
    let temp = tempfile::Builder::new().suffix(".qnt").tempfile().expect("create temp spec");
    fs::write(temp.path(), source.replace(from, to)).expect("write the mutant");
    config.gen_config.spec = temp.path().to_string_lossy().into_owned();
    run_test(driver, config)
  }
  .expect_err("the mutant must diverge from the controllers");
  let recorded = mismatch.borrow_mut().take();
  recorded.unwrap_or_else(|| panic!("the mutant must record a state divergence: {error:#}"))
}
