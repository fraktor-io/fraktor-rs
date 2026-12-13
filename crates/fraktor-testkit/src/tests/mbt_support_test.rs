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

//! Shared helpers for the `quint-connect` model-based tests of the crate.
//!
//! The tests run `quint run --mbt` from the crate root, so a spec path is
//! relative to it (`specs/<name>.qnt`). The CI quint job runs them with
//! `cargo test -p fraktor-testkit --lib _mbt_test:: -- --ignored`.

use std::{
  cell::RefCell,
  env,
  fmt::{self, Debug, Formatter},
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  result,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

/// Replays `samples` random traces of `spec`, of at most `steps` steps, from
/// `seed`, against `driver`.
pub(crate) fn run_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  seed: &str,
  samples: usize,
  steps: usize,
  driver: D,
) -> Result {
  let config = Config {
    test_name: String::from(test_name),
    gen_config: RunConfig {
      spec: String::from(spec),
      main: None,
      init: None,
      step: None,
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: String::from(seed),
    },
  };
  run_test(driver, config)
}

struct TempDir {
  path: PathBuf,
}

impl TempDir {
  fn new(prefix: &str) -> Self {
    Self::new_in(&env::temp_dir(), prefix)
  }

  fn new_in(base: &Path, prefix: &str) -> Self {
    Self { path: reserve_temp_dir_in(base, prefix) }
  }

  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.path));
  }
}

fn reserve_temp_dir_in(base: &Path, prefix: &str) -> PathBuf {
  let pid = process::id();
  let mut attempt = 0_u32;
  loop {
    let dir = base.join(format!("{prefix}-{pid}-{attempt}"));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

/// A copy of a spec with one text changed, written to its own temporary
/// directory and removed on drop. A negative control replays its traces.
pub(crate) struct Mutant {
  _dir: TempDir,
  spec: PathBuf,
}

impl Mutant {
  /// Copies `spec` with its only occurrence of `from` replaced by `to`.
  pub(crate) fn new(name: &str, spec: &str, from: &str, to: &str) -> Self {
    let text = fs::read_to_string(spec).expect("read the spec");
    assert_eq!(text.matches(from).count(), 1, "the mutation `{name}` names one place in {spec}");
    let dir = TempDir::new(&format!("fraktor-testkit-mbt-{name}"));
    let file = PathBuf::from(spec).file_name().map(PathBuf::from).expect("the spec names a file");
    let spec = dir.path().join(file);
    fs::write(&spec, text.replace(from, to)).expect("write the mutant");
    Self { _dir: dir, spec }
  }

  /// The path of the mutated spec.
  pub(crate) fn spec(&self) -> &str {
    self.spec.to_str().expect("a UTF-8 temporary path")
  }
}

/// The first state at which a replay differs from its model.
struct Divergence {
  action: String,
  model: String,
  implementation: String,
  expected: bool,
}

struct Observation<S> {
  action: String,
  differs: fn(&S, &S) -> bool,
  divergence: Option<Divergence>,
}

/// `D` with each state compared through [`ObservedState`], which keeps the
/// first divergence in the shared observation. This copies the one in the
/// tests of `fraktor-actor`, which this crate cannot reach.
pub(crate) struct ObservedDriver<D: Driver> {
  driver: D,
  observation: Rc<RefCell<Observation<D::State>>>,
}

impl<D: Driver> Driver for ObservedDriver<D> {
  type State = ObservedState<D>;

  fn step(&mut self, step: &Step) -> Result {
    self.observation.borrow_mut().action.clone_from(&step.action_taken);
    self.driver.step(step)
  }

  fn config() -> quint_connect::Config {
    D::config()
  }
}

/// A state of `D`. The runner compares the model's state, which has no
/// observation, with the implementation's.
pub(crate) struct ObservedState<D: Driver> {
  state: D::State,
  observation: Option<Rc<RefCell<Observation<D::State>>>>,
}

impl<D: Driver> Debug for ObservedState<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    self.state.fmt(f)
  }
}

impl<'de, D: Driver> Deserialize<'de> for ObservedState<D> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> result::Result<Self, De::Error> {
    D::State::deserialize(deserializer).map(|state| Self { state, observation: None })
  }
}

impl<D: Driver> PartialEq for ObservedState<D> {
  fn eq(&self, other: &Self) -> bool {
    let same = self.state == other.state;
    let (model, implementation) = if self.observation.is_some() { (other, self) } else { (self, other) };
    if let (false, Some(observation)) = (same, implementation.observation.as_ref()) {
      let mut observation = observation.borrow_mut();
      if observation.divergence.is_none() {
        let divergence = Divergence {
          action: observation.action.clone(),
          model: format!("{:#?}", model.state),
          implementation: format!("{:#?}", implementation.state),
          expected: (observation.differs)(&model.state, &implementation.state),
        };
        observation.divergence = Some(divergence);
      }
    }
    same
  }
}

impl<D: Driver> State<ObservedDriver<D>> for ObservedState<D> {
  fn from_driver(driver: &ObservedDriver<D>) -> Result<Self> {
    Ok(Self { state: D::State::from_driver(&driver.driver)?, observation: Some(driver.observation.clone()) })
  }
}

/// Asserts that `replay`, which runs `driver` against the traces of a
/// negative control, is rejected at the first state that differs from the
/// model, where `differs(model, implementation)` holds. A rejection on any
/// other difference does not show that the implementation keeps the rule the
/// control breaks (#979).
pub(crate) fn assert_rejected_as_named<D: Driver>(
  name: &str,
  driver: D,
  differs: fn(&D::State, &D::State) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) {
  assert_rejected(name, None, driver, differs, replay);
}

/// Requires the first mismatch to follow `at` when it is specified.
pub(super) fn assert_rejected<D: Driver>(
  name: &str,
  at: Option<&str>,
  driver: D,
  differs: fn(&D::State, &D::State) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) {
  let observation = Rc::new(RefCell::new(Observation { action: String::new(), differs, divergence: None }));
  let result = replay(ObservedDriver { driver, observation: observation.clone() });
  let divergence = observation.borrow_mut().divergence.take();
  let expected_at = at.map_or_else(String::new, |action| format!(" after {action}"));
  match (result, divergence) {
    | (Err(error), Some(divergence))
      if error.to_string() == "State invariant failed"
        && at.is_none_or(|action| divergence.action == action)
        && divergence.expected =>
    {},
    | (Err(error), Some(divergence)) => panic!(
      "{name}: expected a rejection{expected_at} on the named difference, got `{error}` after {}\nmodel: {}\nimplementation: {}",
      divergence.action, divergence.model, divergence.implementation,
    ),
    | (result, _) => panic!("{name}: expected a rejection{expected_at}, got {result:?}"),
  }
}

#[test]
fn temp_dir_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempDir::new("fraktor-testkit-mbt-collision");
  let prefix = "fraktor-testkit-mbt-dup";
  let existing = sandbox.path().join(format!("{prefix}-{}-0", process::id()));
  fs::create_dir(&existing).expect("create pre-existing dir");
  let sentinel = existing.join("sentinel.txt");
  fs::write(&sentinel, "keep").expect("write sentinel");

  let allocated_path = {
    let allocated = TempDir::new_in(sandbox.path(), prefix);
    assert_ne!(allocated.path(), existing);
    assert!(allocated.path().is_dir());
    assert_eq!(fs::read_to_string(&sentinel).expect("read sentinel"), "keep");
    allocated.path().to_path_buf()
  };

  assert!(!allocated_path.exists());
  assert!(existing.is_dir());
  assert_eq!(fs::read_to_string(&sentinel).expect("sentinel survives drop"), "keep");
}
