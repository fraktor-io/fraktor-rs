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

//! Shared helpers for `quint-connect` model-based tests.
//!
//! Runtime `QUINT_SEED` environment-variable switching is supported only when
//! tests invoke [`run_mbt`]. The `#[quint_run]` attribute macro from
//! `quint-connect 0.1.2` reads `option_env!("QUINT_SEED")` at compile time and
//! does not observe runtime environment variables.
//!
//! `QUINT_SEED` resolution in [`run_mbt`]:
//! - unset or empty: uses the test's pinned `default_seed` for reproducible CI runs;
//! - `"random"`: draws a fresh random hex seed via `std::collections::hash_map::RandomState`;
//! - any other value: passes that seed directly to `quint run`.

use alloc::{
  borrow::ToOwned,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{
  cell::RefCell,
  fmt::{self, Debug, Formatter},
  hash::BuildHasher,
  result,
};
use std::{
  collections::hash_map::RandomState,
  env, fs,
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

fn fresh_random_seed() -> String {
  let seed = (RandomState::new().hash_one(0_u64) & 0xffff_ffff) as u32;
  format!("0x{seed:x}")
}

fn resolve_seed(default_seed: &str) -> String {
  match env::var("QUINT_SEED") {
    | Ok(value) if value.eq_ignore_ascii_case("random") => fresh_random_seed(),
    | Ok(value) if !value.is_empty() => value,
    | _ => default_seed.to_string(),
  }
}

pub(crate) fn named_mbt_config(spec: &str, run: &str, seed: &str) -> Config<TestConfig> {
  Config {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: spec.to_string(),
      main: None,
      test: run.to_string(),
      max_samples: Some(1),
      seed: seed.to_string(),
    },
  }
}

pub(crate) fn run_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) {
  if let Err(err) = replay_mbt(test_name, spec, main, &resolve_seed(default_seed), max_samples, max_steps, driver) {
    panic!("{err}");
  }
}

/// Replays traces of `spec` from `seed` and answers the outcome, so that a
/// negative control can expect the replay to fail.
pub(crate) fn replay_mbt<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) -> Result {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: main.map(str::to_string),
      init: None,
      step: None,
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: seed.to_string(),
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

/// A parameterised model of `crates/fraktor-actor/specs` run on its own: a copy of
/// `<model>.qnt`, with `from` replaced by `to` when a mutation is given, next
/// to a module `main` that imports it with `params`. Both live in a temporary
/// directory that is removed on drop. quint resolves an import relative to the
/// importing file, so the model is copied next to the module.
pub(crate) struct ModelEntry {
  _dir: TempDir,
  spec: String,
}

impl ModelEntry {
  pub(crate) fn new(model: &str, main: &str, params: &str, mutation: Option<(&str, &str)>) -> Self {
    let source = fs::read_to_string(format!("../../crates/fraktor-actor/specs/{model}.qnt")).expect("read the model");
    let text = match mutation {
      | Some((from, to)) => {
        assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {model}.qnt");
        source.replace(from, to)
      },
      | None => source,
    };
    let dir = TempDir::new(&format!("fraktor-actor-mbt-{model}"));
    fs::write(dir.path().join(format!("{model}.qnt")), text).expect("copy the model");
    let entry = dir.path().join("entry.qnt");
    fs::write(&entry, format!("module {main} {{\n  import {model}_model({params}).* from \"./{model}\"\n}}\n"))
      .expect("write the entry module");
    let spec = entry.to_str().expect("a UTF-8 temporary path").to_string();
    Self { _dir: dir, spec }
  }

  pub(crate) fn spec(&self) -> &str {
    &self.spec
  }
}

/// A mutant of a spec for [`assert_rejects_mutants`]: the spec with `from`
/// replaced by `to`, whose traces the implementation must reject where
/// `differs(model, implementation)` holds. A random trace does not fix the
/// action at which the replay first differs, so only the difference is named
/// (#979).
pub(crate) struct TraceMutant<'a, S> {
  pub(crate) name: &'a str,
  pub(crate) from: &'a str,
  pub(crate) to: &'a str,
  pub(crate) differs: fn(&S, &S) -> bool,
}

/// Asserts that `driver` rejects the traces of each mutant of `spec`: a copy
/// of the spec (a path under the crate, as `run_mbt` takes it) with `from`
/// replaced by `to`, in a temporary directory of its own. Each mutant is
/// replayed with the same seed and bounds as the spec's own model-based test,
/// and the replay must stop at the first state where the model and the
/// implementation differ, on the difference the mutant names (#739, #979).
pub(crate) fn assert_rejects_mutants<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  (seed, max_samples, max_steps): (&str, usize, usize),
  mutants: &[TraceMutant<'_, D::State>],
  driver: impl Fn() -> D,
) {
  let unfixed: Vec<_> = mutants.iter().map(|mutant| (mutant, None)).collect();
  reject_each_mutant(test_name, spec, main, (seed, max_samples, max_steps), &unfixed, driver);
}

/// [`assert_rejects_mutants`] for a spec whose traces each mutant breaks at a
/// known action: each mutant names, beside the difference, the action after
/// which the replay first differs from the model.
pub(crate) fn assert_rejects_mutants_at<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  bounds: (&str, usize, usize),
  mutants: &[(TraceMutant<'_, D::State>, &str)],
  driver: impl Fn() -> D,
) {
  let fixed: Vec<_> = mutants.iter().map(|(mutant, at)| (mutant, Some(*at))).collect();
  reject_each_mutant(test_name, spec, main, bounds, &fixed, driver);
}

fn reject_each_mutant<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  (seed, max_samples, max_steps): (&str, usize, usize),
  mutants: &[(&TraceMutant<'_, D::State>, Option<&str>)],
  driver: impl Fn() -> D,
) {
  let source = fs::read_to_string(spec).expect("read the spec");
  let file = Path::new(spec).file_name().expect("a spec file").to_owned();
  assert_all_rejected(mutants.iter().map(|&(&TraceMutant { name, from, to, differs }, at)| {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in {spec}");
    let dir = TempDir::new(&format!("fraktor-actor-mutant-{name}"));
    let path = dir.path().join(&file);
    fs::write(&path, source.replacen(from, to, 1)).expect("write the mutant");
    let path = path.to_str().expect("a UTF-8 temporary path");
    rejected_as_named(&format!("{test_name} {name}"), driver(), at, differs, |observed| {
      replay_mbt(&format!("{test_name} {name}"), path, main, seed, max_samples, max_steps, observed)
    })
  }));
}

/// `source` without the `.expect(...)` of its runs. A mutant breaks what the
/// runs expect, and `quint test` writes no trace for a run that fails.
pub(crate) fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let mut end = rest.len();
    for (offset, ch) in rest[at..].char_indices() {
      match ch {
        | '(' => depth += 1,
        | ')' => {
          depth -= 1;
          if depth == 0 {
            end = at + offset + 1;
            break;
          }
        },
        | _ => {},
      }
    }
    rest = &rest[end..];
  }
  kept.push_str(rest);
  kept
}

/// A mutant of a spec for [`assert_rejects_run_mutants`]: the spec with `from`
/// replaced by `to`, whose run `run` the implementation must reject at the
/// state after action `at`, where `differs(model, implementation)` holds. A
/// rejection anywhere else does not show that the implementation keeps the rule
/// the mutant breaks (#969).
pub(crate) struct RunMutant<'a, S> {
  pub(crate) name: &'a str,
  pub(crate) from: &'a str,
  pub(crate) to: &'a str,
  pub(crate) run: &'a str,
  pub(crate) at: &'a str,
  pub(crate) differs: fn(&S, &S) -> bool,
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
/// first divergence in the shared observation.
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

/// Replays `driver` through `replay`, which runs it against the traces of a
/// negative control, and answers whether the replay was rejected as `name`
/// says: at the first state that differs from the model, after the action
/// `at` when the control fixes it, and where `differs(model, implementation)`
/// holds. A rejection on any other difference does not show that the
/// implementation keeps the rule the control breaks (#969, #979).
pub(crate) fn rejected_as_named<D: Driver>(
  name: &str,
  driver: D,
  at: Option<&str>,
  differs: fn(&D::State, &D::State) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) -> result::Result<(), String> {
  let observation = Rc::new(RefCell::new(Observation { action: String::new(), differs, divergence: None }));
  let result = replay(ObservedDriver { driver, observation: observation.clone() });
  let divergence = observation.borrow_mut().divergence.take();
  let expected_at = at.map_or_else(String::new, |at| format!(" after {at}"));
  match (result, divergence) {
    | (Err(error), Some(divergence))
      if error.to_string() == "State invariant failed"
        && at.is_none_or(|at| divergence.action == at)
        && divergence.expected =>
    {
      Ok(())
    },
    | (Err(error), Some(divergence)) => Err(format!(
      "{name}: expected a rejection{expected_at} on the difference it names, got `{error}` after {}\nmodel: {}\nimplementation: {}",
      divergence.action, divergence.model, divergence.implementation
    )),
    | (result, _) => Err(format!("{name}: expected a rejection{expected_at}, got {result:?}")),
  }
}

/// Asserts that each negative control was rejected as it names, listing every
/// one that was not.
pub(crate) fn assert_all_rejected(verdicts: impl IntoIterator<Item = result::Result<(), String>>) {
  let failures: Vec<String> = verdicts.into_iter().filter_map(result::Result::err).collect();
  assert!(failures.is_empty(), "the implementation does not reject these controls as named:\n{}", failures.join("\n"));
}

/// Asserts that `driver` rejects one named run of each mutant of `spec`, the
/// way [`assert_rejects_mutants`] does for random traces: each mutant is a
/// copy of the spec with `from` replaced by `to` and without the `.expect(...)`
/// of its runs, and its run is replayed with `seed` (#739). The replay must
/// stop at the state the mutant names, on the difference it names (#969).
pub(crate) fn assert_rejects_run_mutants<D: Driver>(
  spec: &str,
  seed: &str,
  mutants: &[RunMutant<'_, D::State>],
  driver: impl Fn() -> D,
) {
  let source = fs::read_to_string(spec).expect("read the spec");
  let file = Path::new(spec).file_name().expect("a spec file").to_owned();
  assert_all_rejected(mutants.iter().map(|&RunMutant { name, from, to, run, at, differs }| {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in {spec}");
    let dir = TempDir::new(&format!("fraktor-actor-run-mutant-{name}"));
    let path = dir.path().join(&file);
    fs::write(&path, without_expects(&source.replacen(from, to, 1))).expect("write the mutant");
    let mut config = named_mbt_config(path.to_str().expect("a UTF-8 temporary path"), run, seed);
    config.test_name = format!("{run} {name}");
    rejected_as_named(&format!("{run} {name}"), driver(), Some(at), differs, |observed| run_test(observed, config))
  }));
}

/// Runs `driver` against the traces of `spec` that take `step` instead of the
/// spec's own `step` action, for a spec that keeps a narrower step for the
/// model-based test of one behavior.
pub(crate) fn run_mbt_with_step<D: Driver>(
  test_name: &str,
  spec: &str,
  step: &str,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) {
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(default_seed),
    },
  };
  if let Err(err) = run_test(driver, config) {
    panic!("{err}");
  }
}

pub(crate) fn pick_i64(step: &Step, name: &str) -> Result<i64> {
  let pick = step.nondet_picks.get(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(i64::deserialize(pick.clone())?)
}

pub(crate) fn pick_bool(step: &Step, name: &str) -> Result<bool> {
  let pick = step.nondet_picks.get(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(bool::deserialize(pick.clone())?)
}

pub(crate) fn pick_enum<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  pick_value(step, name)
}

pub(crate) fn pick_value<T: DeserializeOwned>(step: &Step, name: &str) -> Result<T> {
  let pick = step.nondet_picks.get(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

#[test]
fn temp_dir_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempDir::new("fraktor-actor-mbt-collision");
  let prefix = "fraktor-actor-mutant-dup";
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
