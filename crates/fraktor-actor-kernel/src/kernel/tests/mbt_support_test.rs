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
struct MutantTarget<'a> {
  test_name: &'a str,
  spec: &'a str,
  main: Option<&'a str>,
  bounds: (&'a str, usize, usize),
}

pub(crate) fn assert_rejects_mutants<D: Driver>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  (seed, max_samples, max_steps): (&str, usize, usize),
  mutants: &[TraceMutant<'_, D::State>],
  driver: impl Fn() -> D,
) {
  let unfixed: Vec<_> = mutants.iter().map(|mutant| (mutant, None)).collect();
  let target = MutantTarget { test_name, spec, main, bounds: (seed, max_samples, max_steps) };
  reject_each_mutant(&target, &unfixed, default_trace_start, driver);
}

/// [`assert_rejects_mutants`] with an explicit trace-start predicate for specs
/// whose initial step is not named `"init"` or `"Init"`.
pub(crate) fn assert_rejects_mutants_with_start<D: Driver>(
  test_name: &str,
  spec: &str,
  bounds: (&str, usize, usize),
  mutants: &[TraceMutant<'_, D::State>],
  is_trace_start: fn(&Step) -> bool,
  driver: impl Fn() -> D,
) {
  let unfixed: Vec<_> = mutants.iter().map(|mutant| (mutant, None)).collect();
  let target = MutantTarget { test_name, spec, main: None, bounds };
  reject_each_mutant(&target, &unfixed, is_trace_start, driver);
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
  let target = MutantTarget { test_name, spec, main, bounds };
  reject_each_mutant(&target, &fixed, default_trace_start, driver);
}

/// [`assert_rejects_mutants_at`] with an explicit trace-start predicate.
pub(crate) fn assert_rejects_mutants_at_with_start<D: Driver>(
  test_name: &str,
  spec: &str,
  bounds: (&str, usize, usize),
  mutants: &[(TraceMutant<'_, D::State>, &str)],
  is_trace_start: fn(&Step) -> bool,
  driver: impl Fn() -> D,
) {
  let fixed: Vec<_> = mutants.iter().map(|(mutant, at)| (mutant, Some(*at))).collect();
  let target = MutantTarget { test_name, spec, main: None, bounds };
  reject_each_mutant(&target, &fixed, is_trace_start, driver);
}

fn reject_each_mutant<D: Driver>(
  target: &MutantTarget<'_>,
  mutants: &[(&TraceMutant<'_, D::State>, Option<&str>)],
  is_trace_start: fn(&Step) -> bool,
  driver: impl Fn() -> D,
) {
  let (seed, max_samples, max_steps) = target.bounds;
  let source = fs::read_to_string(target.spec).expect("read the spec");
  let file = Path::new(target.spec).file_name().expect("a spec file").to_owned();
  assert_all_rejected(mutants.iter().map(|&(&TraceMutant { name, from, to, differs }, at)| {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in {}", target.spec);
    let dir = TempDir::new(&format!("fraktor-actor-mutant-{name}"));
    let path = dir.path().join(&file);
    fs::write(&path, source.replacen(from, to, 1)).expect("write the mutant");
    let path = path.to_str().expect("a UTF-8 temporary path");
    let expectation = RejectionExpectation { at, differs, is_trace_start, expected_traces: Some(max_samples) };
    let label = format!("{} {name}", target.test_name);
    rejected_with_expectation(&label, driver(), expectation, |observed| {
      replay_mbt(&label, path, target.main, seed, max_samples, max_steps, observed)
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

/// Default trace-start predicate for specs whose initial action is `"init"` or
/// `"Init"`.
pub(crate) fn default_trace_start(step: &Step) -> bool {
  matches!(step.action_taken.as_str(), "init" | "Init")
}

/// The first state at which a trace differs from its model.
struct Divergence {
  action: String,
  model: String,
  implementation: String,
  expected: bool,
}

struct RejectionExpectation<'a, S> {
  at: Option<&'a str>,
  differs: fn(&S, &S) -> bool,
  is_trace_start: fn(&Step) -> bool,
  expected_traces: Option<usize>,
}

struct Observation<S> {
  action: String,
  differs: fn(&S, &S) -> bool,
  is_trace_start: fn(&Step) -> bool,
  traces_started: usize,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
}

impl<S> Observation<S> {
  fn new(differs: fn(&S, &S) -> bool, is_trace_start: fn(&Step) -> bool) -> Self {
    Self {
      action: String::new(),
      differs,
      is_trace_start,
      traces_started: 0,
      trace_diverged: false,
      divergences: Vec::new(),
    }
  }

  fn begin_step(&mut self, action: &str, starts_trace: bool) -> bool {
    if self.traces_started == 0 || starts_trace {
      self.traces_started += 1;
      self.trace_diverged = false;
    }
    if self.trace_diverged {
      return false;
    }
    self.action.clear();
    self.action.push_str(action);
    true
  }

  fn observe_state(&mut self, model: &S, implementation: &S)
  where
    S: Debug + PartialEq,
  {
    if !self.trace_diverged && model != implementation {
      let divergence = Divergence {
        action: self.action.clone(),
        model: format!("{model:#?}"),
        implementation: format!("{implementation:#?}"),
        expected: (self.differs)(model, implementation),
      };
      self.divergences.push(divergence);
      self.trace_diverged = true;
    }
  }

  fn verdict(
    &self,
    name: &str,
    at: Option<&str>,
    expected_traces: Option<usize>,
    replay_result: Result,
  ) -> result::Result<(), String> {
    let expected_at = at.map_or_else(String::new, |action| format!(" after {action}"));
    if let Err(error) = replay_result {
      return Err(format!("{name}: expected a rejection{expected_at}, got replay error `{error}`"));
    }
    if let Some(expected) = expected_traces {
      if self.traces_started < expected {
        return Err(format!(
          "{name}: expected at least {expected} traces, observed {} trace starts; pass an explicit trace-start predicate",
          self.traces_started
        ));
      }
    }
    if self.divergences.is_empty() {
      return Err(format!(
        "{name}: expected a rejection{expected_at}, but all {} trace(s) matched the model",
        self.traces_started
      ));
    }
    let mut unexpected: Vec<String> = self
      .divergences
      .iter()
      .filter(|divergence| !(at.is_none_or(|action| divergence.action == action) && divergence.expected))
      .map(|divergence| {
        format!(
          "after {}\nmodel: {}\nimplementation: {}",
          divergence.action, divergence.model, divergence.implementation
        )
      })
      .collect();
    if unexpected.is_empty() {
      return Ok(());
    }
    unexpected.sort();
    Err(format!(
      "{name}: expected every failing trace to diverge{expected_at} on the named difference, but {}/{} failing trace(s) did not (first sorted mismatch {} )",
      unexpected.len(),
      self.divergences.len(),
      unexpected[0]
    ))
  }
}

/// `D` with each state compared through [`ObservedState`], which keeps the
/// first divergence of every failing trace so the verdict is independent of
/// trace replay order.
pub(crate) struct ObservedDriver<D: Driver> {
  driver: D,
  observation: Rc<RefCell<Observation<D::State>>>,
}

impl<D: Driver> Driver for ObservedDriver<D> {
  type State = ObservedState<D>;

  fn step(&mut self, step: &Step) -> Result {
    let should_run = {
      let mut observation = self.observation.borrow_mut();
      let starts_trace = (observation.is_trace_start)(step);
      observation.begin_step(&step.action_taken, starts_trace)
    };
    if should_run {
      self.driver.step(step)?;
    }
    Ok(())
  }

  fn config() -> quint_connect::Config {
    D::config()
  }
}

/// A state of `D`. The runner compares the model's state, which has no
/// observation, with the implementation's.
pub(crate) struct ObservedState<D: Driver> {
  state: Option<D::State>,
  observation: Option<Rc<RefCell<Observation<D::State>>>>,
}

impl<D: Driver> Debug for ObservedState<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    self.state.fmt(f)
  }
}

impl<'de, D: Driver> Deserialize<'de> for ObservedState<D> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> result::Result<Self, De::Error> {
    D::State::deserialize(deserializer).map(|state| Self { state: Some(state), observation: None })
  }
}

impl<D: Driver> PartialEq for ObservedState<D> {
  fn eq(&self, other: &Self) -> bool {
    let (model, implementation) = if self.observation.is_some() { (other, self) } else { (self, other) };
    if let (Some(model_state), Some(impl_state), Some(observation)) =
      (&model.state, &implementation.state, implementation.observation.as_ref())
    {
      observation.borrow_mut().observe_state(model_state, impl_state);
    }
    true
  }
}

impl<D: Driver> State<ObservedDriver<D>> for ObservedState<D> {
  fn from_driver(driver: &ObservedDriver<D>) -> Result<Self> {
    if driver.observation.borrow().trace_diverged {
      return Ok(Self { state: None, observation: Some(Rc::clone(&driver.observation)) });
    }
    Ok(Self { state: Some(D::State::from_driver(&driver.driver)?), observation: Some(Rc::clone(&driver.observation)) })
  }
}

/// Replays `driver` through `replay`, which runs it against the traces of a
/// negative control, and answers whether every failing trace was rejected as
/// `name` says (with at least one failing trace): at the first state that
/// differs from the model, after the action `at` when the control fixes it,
/// and where `differs(model, implementation)` holds (#969, #979).
pub(crate) fn rejected_as_named<D: Driver>(
  name: &str,
  driver: D,
  at: Option<&str>,
  differs: fn(&D::State, &D::State) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) -> result::Result<(), String> {
  let expectation = RejectionExpectation { at, differs, is_trace_start: default_trace_start, expected_traces: None };
  rejected_with_expectation(name, driver, expectation, replay)
}

/// [`rejected_as_named`] with an explicit trace-start predicate for specs
/// whose initial step is not named `"init"` or `"Init"`.
pub(crate) fn rejected_as_named_with_start<D: Driver>(
  name: &str,
  driver: D,
  at: Option<&str>,
  differs: fn(&D::State, &D::State) -> bool,
  is_trace_start: fn(&Step) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) -> result::Result<(), String> {
  let expectation = RejectionExpectation { at, differs, is_trace_start, expected_traces: None };
  rejected_with_expectation(name, driver, expectation, replay)
}

fn rejected_with_expectation<D: Driver>(
  name: &str,
  driver: D,
  expectation: RejectionExpectation<'_, D::State>,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) -> result::Result<(), String> {
  let observation = Rc::new(RefCell::new(Observation::new(expectation.differs, expectation.is_trace_start)));
  let result = replay(ObservedDriver { driver, observation: Rc::clone(&observation) });
  let verdict = observation.borrow().verdict(name, expectation.at, expectation.expected_traces, result);
  verdict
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

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct SyntheticState {
  a: i32,
  b: i32,
}

#[derive(Default)]
struct SyntheticDriver {
  state: SyntheticState,
}

impl Driver for SyntheticDriver {
  type State = SyntheticState;

  fn step(&mut self, _step: &Step) -> Result {
    Ok(())
  }
}

impl State<SyntheticDriver> for SyntheticState {
  fn from_driver(driver: &SyntheticDriver) -> Result<Self> {
    Ok(driver.state.clone())
  }
}

fn replay_synthetic_traces(
  mut observed: ObservedDriver<SyntheticDriver>,
  traces: &[&[(&str, SyntheticState, SyntheticState)]],
) -> Result {
  for trace in traces {
    for (action, model_state, impl_state) in *trace {
      let starts_trace = matches!(*action, "init" | "Init");
      let should_run = observed.observation.borrow_mut().begin_step(action, starts_trace);
      if should_run {
        observed.driver.state = impl_state.clone();
      }
      let model = ObservedState { state: Some(model_state.clone()), observation: None };
      let actual = ObservedState::from_driver(&observed)?;
      if model != actual {
        return Err(io::Error::other("State invariant failed").into());
      }
    }
  }
  Ok(())
}

#[test]
fn rejected_as_named_rejects_partial_trace_match_regardless_of_order() {
  let matching_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 1, b: 0 }, SyntheticState { a: 0, b: 0 }),
  ];
  let wrong_diff_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 0, b: 1 }, SyntheticState { a: 0, b: 0 }),
  ];
  let differs = |model: &SyntheticState, rust: &SyntheticState| model.a != rust.a;

  let matching_first = rejected_as_named("partial", SyntheticDriver::default(), Some("act"), differs, |observed| {
    replay_synthetic_traces(observed, &[matching_trace, wrong_diff_trace])
  });
  let wrong_first = rejected_as_named("partial", SyntheticDriver::default(), Some("act"), differs, |observed| {
    replay_synthetic_traces(observed, &[wrong_diff_trace, matching_trace])
  });

  assert!(matching_first.is_err(), "matching trace first must still reject partial mutant: {matching_first:?}");
  assert!(wrong_first.is_err(), "wrong-diff trace first must reject partial mutant: {wrong_first:?}");
  assert_eq!(matching_first, wrong_first, "verdict must be independent of trace order");
}

#[test]
fn rejected_as_named_accepts_when_every_failing_trace_matches_in_any_order() {
  let matching_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 1, b: 0 }, SyntheticState { a: 0, b: 0 }),
    // Secondary mismatch after the first divergence in the same trace must be ignored.
    ("other", SyntheticState { a: 0, b: 9 }, SyntheticState { a: 0, b: 0 }),
  ];
  let clean_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
  ];
  let differs = |model: &SyntheticState, rust: &SyntheticState| model.a != rust.a;

  assert_eq!(
    rejected_as_named("subset-clean", SyntheticDriver::default(), Some("act"), differs, |observed| {
      replay_synthetic_traces(observed, &[matching_trace, clean_trace])
    }),
    Ok(())
  );
  assert_eq!(
    rejected_as_named("subset-clean", SyntheticDriver::default(), Some("act"), differs, |observed| {
      replay_synthetic_traces(observed, &[clean_trace, matching_trace])
    }),
    Ok(())
  );
  let all_clean = rejected_as_named("all-clean", SyntheticDriver::default(), Some("act"), differs, |observed| {
    replay_synthetic_traces(observed, &[clean_trace, clean_trace])
  });
  assert!(all_clean.is_err(), "all-clean traces must not satisfy negative control: {all_clean:?}");
}

#[test]
fn rejected_with_expectation_catches_missed_trace_boundaries() {
  let matching_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 1, b: 0 }, SyntheticState { a: 0, b: 0 }),
  ];
  let expectation = RejectionExpectation {
    at: Some("act"),
    differs: |model: &SyntheticState, rust: &SyntheticState| model.a != rust.a,
    is_trace_start: default_trace_start,
    expected_traces: Some(3),
  };
  let verdict = rejected_with_expectation("missed-boundary", SyntheticDriver::default(), expectation, |observed| {
    replay_synthetic_traces(observed, &[matching_trace, matching_trace])
  });
  assert!(verdict.is_err(), "mismatched trace-start count must fail loudly: {verdict:?}");
}
