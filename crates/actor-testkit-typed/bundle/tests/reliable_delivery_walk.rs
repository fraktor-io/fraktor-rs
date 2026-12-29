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
  fs, io, mem,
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

  /// Begins a walk whose `init` picks where it starts.
  fn begin_at(_init: &dyn StepView) -> Self {
    Self::begin()
  }

  /// Performs the action of `step`, which may have picked parameters.
  fn perform_step(&mut self, step: &dyn StepView) -> bool {
    self.perform(step.action_taken())
  }

  fn observe(&self) -> Self::Observation;
}

/// The first step after which the model and the controllers differ.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Divergence<O> {
  pub(super) action: String,
  pub(super) model: O,
  pub(super) actual: O,
}

/// The first divergence of every trace.
#[derive(Debug)]
pub(super) struct Verdicts<O> {
  divergences: Vec<Divergence<O>>,
  /// Whether the trace that runs has diverged. The rest of it is skipped.
  diverged: bool,
}

pub(super) type Judge<O> = Rc<RefCell<Verdicts<O>>>;

#[derive(Debug, Deserialize)]
#[serde(from = "O", bound = "O: DeserializeOwned")]
pub(super) struct Snapshot<O> {
  state: O,
  /// The action and the judge of a mutant, on the side of the controllers.
  runtime: Option<(String, Option<Judge<O>>)>,
}

impl<O> From<O> for Snapshot<O> {
  fn from(state: O) -> Self {
    Self { state, runtime: None }
  }
}

impl<O: Clone + PartialEq> PartialEq for Snapshot<O> {
  /// A judge records a difference and reports agreement, so that the next trace is judged too.
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    let Some((action, Some(judge))) = &actual.runtime else {
      return false;
    };
    let mut verdicts = judge.borrow_mut();
    if !verdicts.diverged {
      verdicts.diverged = true;
      verdicts.divergences.push(Divergence {
        action: action.clone(),
        model: model.state.clone(),
        actual: actual.state.clone(),
      });
    }
    true
  }
}

impl<W: Walk> State<WalkDriver<W>> for Snapshot<W::Observation> {
  fn from_driver(driver: &WalkDriver<W>) -> Result<Self> {
    let walk = driver.walk.as_ref().expect("init before state");
    Ok(Self { state: walk.observe(), runtime: Some((driver.action.clone(), driver.judge.clone())) })
  }
}

/// Plays the steps of a trace on a walk. The test file of each walk implements `Driver` for it.
pub(super) struct WalkDriver<W: Walk> {
  walk: Option<W>,
  action: String,
  /// Only for a mutant.
  judge: Option<Judge<W::Observation>>,
}

impl<W: Walk> Default for WalkDriver<W> {
  fn default() -> Self {
    Self { walk: None, action: String::new(), judge: None }
  }
}

impl<W: Walk> WalkDriver<W> {
  /// A driver for a mutant, which records the first divergence of every trace.
  pub(super) fn judging() -> (Self, Judge<W::Observation>) {
    let judge = Rc::new(RefCell::new(Verdicts { divergences: Vec::new(), diverged: false }));
    (Self { judge: Some(Rc::clone(&judge)), ..Self::default() }, judge)
  }

  fn has_diverged(&self) -> bool {
    self.judge.as_ref().is_some_and(|judge| judge.borrow().diverged)
  }
}

impl<W: Walk> ReplayDriver for WalkDriver<W> {
  type State = Snapshot<W::Observation>;

  fn step(&mut self, step: &dyn StepView) -> Result {
    step.action_taken().clone_into(&mut self.action);
    if self.action == "init" {
      self.walk = Some(W::begin_at(step));
      if let Some(judge) = &self.judge {
        judge.borrow_mut().diverged = false;
      }
    } else if self.has_diverged() {
      return Ok(());
    } else if !self.walk.as_mut().expect("init before a step").perform_step(step) {
      return Err(io::Error::other(format!("unexpected action {}", self.action)).into());
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

/// The value that `step` picked for `name`.
pub(super) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("`{name}`: {error}"))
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
  /// Writes `source` under the file name of `spec`, beside the specs that it imports.
  pub(super) fn write(spec: &str, source: &str) -> Self {
    let dir = tempfile::tempdir().expect("isolate the mutant");
    let path = dir.path().join(Path::new(spec).file_name().expect("a spec file"));
    fs::write(&path, source).expect("write the mutant");
    copy_imports(source, Path::new(spec).parent().expect("a spec directory"), dir.path());
    Self { _dir: dir, path }
  }

  pub(super) fn path(&self) -> &Path {
    &self.path
  }
}

/// Copies the specs that `source` imports from its own directory `from` into `to`, where quint
/// looks for them.
fn copy_imports(source: &str, from: &Path, to: &Path) {
  let imports = source.lines().filter(|line| line.trim_start().starts_with("import "));
  for name in imports.filter_map(|line| line.split_once(" from \"./")?.1.split('"').next()) {
    let file = format!("{name}.qnt");
    let imported = fs::read_to_string(from.join(&file)).expect("read an imported spec");
    copy_imports(&imported, from, to);
    fs::write(to.join(&file), imported).expect("write an imported spec");
  }
}

/// Writes `spec` with `from`, which it holds once, replaced by `to`.
pub(super) fn mutant_copy(spec: &str, from: &str, to: &str) -> MutantCopy {
  let source = fs::read_to_string(spec).expect("read the spec");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {spec}: `{from}`");
  MutantCopy::write(spec, &source.replace(from, to))
}

/// The first divergence of every trace of a mutant that has one.
pub(super) fn divergences<O>(replayed: Result, judge: &Judge<O>) -> Vec<Divergence<O>> {
  replayed.expect("the replay reaches the end of every trace");
  let divergences = mem::take(&mut judge.borrow_mut().divergences);
  assert!(!divergences.is_empty(), "the mutant must diverge from the controllers");
  divergences
}

#[test]
fn a_mutant_copy_keeps_the_file_name_of_its_spec() {
  let spec = "../../actor-typed/kernel/specs/impl/typed_delivery_impl.qnt";
  let copy = mutant_copy(spec, "module typed_delivery ", "module typed_delivery_mutant ");
  assert_eq!(copy.path().file_name(), Path::new(spec).file_name(), "the evidence check finds the spec by this name");
  let written = fs::read_to_string(copy.path()).expect("read the mutant");
  assert!(written.contains("module typed_delivery_mutant "), "the copy holds the mutation");
}

#[test]
fn a_mutant_copy_stands_beside_the_specs_it_imports() {
  let spec = "../../actor-typed/kernel/specs/interface/typed_delivery_only_flow_control_contract.qnt";
  let copy = mutant_copy(spec, "pure val WINDOW: int = 4", "pure val WINDOW: int = 5");
  let imported = copy.path().with_file_name("typed_delivery_chunked_contract.qnt");
  assert!(fs::read_to_string(imported).expect("read the import").contains("module typed_delivery_chunked_rules "));
}
