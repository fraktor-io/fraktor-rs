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

use std::{
  cell::RefCell,
  fmt::Debug,
  fs, io,
  path::{Path, PathBuf},
  rc::Rc,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{Config, RunConfig},
  Result, State,
};
use serde::{de::DeserializeOwned, Deserialize};
use tempfile::TempDir;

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

pub(super) type Mismatch<O> = Rc<RefCell<Option<Divergence<O>>>>;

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

/// Plays the steps of a trace on a walk. The test file of each walk implements `Driver` for it.
pub(super) struct WalkDriver<W: Walk> {
  walk: Option<W>,
  action: String,
  pub(super) mismatch: Mismatch<W::Observation>,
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

pub(super) fn cached() -> bool {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache
}

/// Replays the cached traces of `config`.
pub(super) fn replay_cached<W: Walk>(config: &Config<RunConfig>, driver: WalkDriver<W>) -> Result {
  ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), config, driver)
}

/// Replays the cached traces of the broken version `name` of `spec`.
pub(super) fn replay_cached_mutant<W: Walk>(spec: &str, name: &str, driver: WalkDriver<W>) -> Result {
  let contract = Path::new(spec).file_stem().expect("a contract").to_string_lossy();
  ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{contract}/mutant/{name}"), driver)
}

/// A broken copy of a spec in a directory of its own, removed on drop.
///
/// The copy keeps the file name of the spec: `xtask mbt-trace-evidence` ties a trace of a spec
/// outside the repository to its registration by that name.
pub(super) struct MutantCopy {
  _dir: TempDir,
  path: PathBuf,
}

impl MutantCopy {
  /// Writes `source` under the file name of `spec`.
  pub(super) fn write(spec: &str, source: &str) -> Self {
    let dir = tempfile::tempdir().expect("isolate the mutant");
    let path = dir.path().join(Path::new(spec).file_name().expect("a spec file"));
    fs::write(&path, source).expect("write the mutant");
    Self { _dir: dir, path }
  }

  pub(super) fn path(&self) -> &Path {
    &self.path
  }
}

/// Writes `spec` with `from`, which it holds once, replaced by `to`.
pub(super) fn mutant_copy(spec: &str, from: &str, to: &str) -> MutantCopy {
  let source = fs::read_to_string(spec).expect("read the spec");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {spec}: `{from}`");
  MutantCopy::write(spec, &source.replace(from, to))
}

/// The state that made the replay of a broken version fail.
pub(super) fn divergence<O: Debug>(replayed: Result, mismatch: &Mismatch<O>) -> Divergence<O> {
  let error = replayed.expect_err("the mutant must diverge from the controllers");
  let recorded = mismatch.borrow_mut().take();
  recorded.unwrap_or_else(|| panic!("the mutant must record a state divergence: {error:#}"))
}

#[test]
fn a_mutant_copy_keeps_the_file_name_of_its_spec() {
  let spec = "../typed/specs/impl/typed_delivery_impl.qnt";
  let copy = mutant_copy(spec, "module typed_delivery ", "module typed_delivery_mutant ");
  assert_eq!(copy.path().file_name(), Path::new(spec).file_name(), "the evidence check finds the spec by this name");
  let written = fs::read_to_string(copy.path()).expect("read the mutant");
  assert!(written.contains("module typed_delivery_mutant "), "the copy holds the mutation");
}
