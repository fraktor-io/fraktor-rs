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
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  result,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

/// Replays `samples` random traces of `spec`, of at most `steps` steps, from
/// `seed`, against `driver`.
pub(crate) fn run_mbt<D>(test_name: &str, spec: &str, seed: &str, samples: usize, steps: usize, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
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
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver)
  } else {
    run_test(driver, config)
  }
}

/// The traces of a spec that [`replay_mbt`] plays.
#[derive(Clone, Copy)]
pub(crate) enum Traces<'a> {
  /// `samples` random walks from `seed`, of at most `steps` steps of the action
  /// `step` of the module `main`.
  Walks { main: &'a str, step: &'a str, seed: &'a str, samples: usize, steps: usize },
  /// The run `run` of the module `main`, once. The run takes no
  /// nondeterministic pick, so its seed does not matter.
  Run { main: &'a str, run: &'a str },
}

/// Replays `traces` of `spec` against `driver`. With `mutant`, the traces are
/// those of a broken version, a [`Mutant`] of the spec, whose explicit name is
/// embedded in `test_name` so every mutant has its own deterministic ITF cache
/// entry key.
pub(crate) fn replay_mbt<D>(
  spec: &str,
  mutant: Option<(&str, &[(&str, &str)])>,
  traces: Traces<'_>,
  driver: D,
) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let (main, name) = match traces {
    | Traces::Walks { main, step, .. } => (main, step),
    | Traces::Run { main, run } => (main, run),
  };
  let temp_mutant = mutant.map(|(mutant_name, edits)| {
    assert!(!edits.is_empty(), "{mutant_name}: mutated replay_mbt requires at least one spec edit");
    (mutant_name, Mutant::with_edits(mutant_name, spec, edits))
  });
  let spec = String::from(temp_mutant.as_ref().map_or(spec, |(_, m)| m.spec()));
  let test_name = match &temp_mutant {
    | Some((mutant_name, _)) => format!("{main}::{name}::{mutant_name}"),
    | None => format!("{main}::{name}"),
  };
  let main = Some(String::from(main));
  let cache_mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache;
  match traces {
    | Traces::Walks { step, seed, samples, steps, .. } => {
      let gen_config = RunConfig {
        spec,
        main,
        init: None,
        step: Some(String::from(step)),
        max_samples: Some(samples),
        max_steps: Some(steps),
        seed: String::from(seed),
      };
      let config = Config { test_name, gen_config };
      if cache_mode {
        ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver)
      } else {
        run_test(driver, config)
      }
    },
    | Traces::Run { run, .. } => {
      let gen_config =
        TestConfig { spec, main, test: String::from(run), max_samples: Some(1), seed: String::from("0x1") };
      let config = Config { test_name, gen_config };
      if cache_mode {
        ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver)
      } else {
        run_test(driver, config)
      }
    },
  }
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

/// Copies the specs that `source` imports from files into `dir`, and answers `source` with the
/// imports naming the copies: quint resolves an import relative to the importing file.
fn copy_imports(source: &str, spec_dir: &Path, dir: &Path) -> String {
  let mut copied = String::with_capacity(source.len());
  for line in source.split_inclusive('\n') {
    let import = line.trim_start().starts_with("import ").then(|| line.split_once(" from \"")).flatten();
    let Some((head, (path, tail))) = import.and_then(|(head, rest)| Some((head, rest.split_once('"')?))) else {
      copied.push_str(line);
      continue;
    };
    let file = spec_dir.join(format!("{path}.qnt"));
    let imported = fs::read_to_string(&file).unwrap_or_else(|error| panic!("read {}: {error}", file.display()));
    let imported = copy_imports(&imported, file.parent().expect("a spec directory"), dir);
    let stem = file.file_stem().expect("a spec name").to_string_lossy();
    fs::write(dir.join(format!("{stem}.qnt")), imported).expect("write the imported spec");
    copied.push_str(&format!("{head} from \"./{stem}\"{tail}"));
  }
  copied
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
    Self::with_edits(name, spec, &[(from, to)])
  }

  /// Copies `spec` with the only occurrence of the first text of each edit
  /// replaced by the second.
  pub(crate) fn with_edits(name: &str, spec: &str, edits: &[(&str, &str)]) -> Self {
    let mut text = fs::read_to_string(spec).expect("read the spec");
    for (from, to) in edits {
      assert_eq!(text.matches(from).count(), 1, "the mutation `{name}` names one place in {spec}");
      text = text.replace(from, to);
    }
    let dir = TempDir::new(&format!("fraktor-testkit-mbt-{name}"));
    let original = Path::new(spec);
    let text = copy_imports(&text, original.parent().expect("a spec directory"), dir.path());
    let spec = dir.path().join(original.file_name().expect("the spec names a file"));
    fs::write(&spec, text).expect("write the mutant");
    Self { _dir: dir, spec }
  }

  /// The path of the mutated spec.
  pub(crate) fn spec(&self) -> &str {
    self.spec.to_str().expect("a UTF-8 temporary path")
  }
}

/// Default trace-start predicate for specs whose initial action is `"init"` or
/// `"Init"`.
pub(super) fn default_trace_start(step: &dyn StepView) -> bool {
  matches!(step.action_taken(), "init" | "Init")
}

/// The first state at which a trace differs from its model.
struct Divergence {
  action: String,
  model: String,
  implementation: String,
  expected: bool,
}

pub(super) struct RejectionExpectation<'a, S> {
  /// Every failing trace first differs after one of these actions. An empty
  /// list allows every action.
  pub(super) at: &'a [&'a str],
  pub(super) differs: fn(&S, &S) -> bool,
  pub(super) is_trace_start: fn(&dyn StepView) -> bool,
  pub(super) expected_traces: Option<usize>,
}

struct Observation<S> {
  action: String,
  differs: fn(&S, &S) -> bool,
  is_trace_start: fn(&dyn StepView) -> bool,
  traces_started: usize,
  trace_diverged: bool,
  divergences: Vec<Divergence>,
}

impl<S> Observation<S> {
  fn new(differs: fn(&S, &S) -> bool, is_trace_start: fn(&dyn StepView) -> bool) -> Self {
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
    at: &[&str],
    expected_traces: Option<usize>,
    replay_result: Result,
  ) -> result::Result<(), String> {
    let expected_at = if at.is_empty() { String::new() } else { format!(" after {}", at.join(" or ")) };
    if let Err(error) = replay_result {
      return Err(format!("{name}: expected a rejection{expected_at}, got replay error `{error:#}`"));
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
      .filter(|divergence| {
        let allowed = at.is_empty() || at.contains(&divergence.action.as_str());
        !(allowed && divergence.expected)
      })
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
      "{name}: expected every failing trace to diverge{expected_at} on the named difference, but {}/{} failing trace(s) did not (first sorted mismatch {})",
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

impl<D> ReplayDriver for ObservedDriver<D>
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  type State = ObservedState<D>;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let should_run = {
      let mut observation = self.observation.borrow_mut();
      let starts_trace = (observation.is_trace_start)(step);
      observation.begin_step(step.action_taken(), starts_trace)
    };
    if should_run {
      ReplayDriver::step(&mut self.driver, step)?;
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    if self.observation.borrow().trace_diverged {
      return Ok(ObservedState { state: None, observation: Some(Rc::clone(&self.observation)) });
    }
    Ok(ObservedState { state: Some(self.driver.observe_state()?), observation: Some(Rc::clone(&self.observation)) })
  }

  fn config() -> ReplayConfig {
    <D as ReplayDriver>::config()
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

/// Asserts that `replay`, which runs `driver` against the traces of a
/// negative control, rejects every failing trace (with at least one failing
/// trace) at its first state that differs from the model, where
/// `differs(model, implementation)` holds (#979).
pub(crate) fn assert_rejected_as_named<D: Driver>(
  name: &str,
  driver: D,
  differs: fn(&D::State, &D::State) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) {
  assert_rejected_at(name, driver, &[], differs, replay);
}

/// [`assert_rejected_as_named`] where the first difference also comes after one
/// of the actions `at`.
pub(crate) fn assert_rejected_at<D: Driver>(
  name: &str,
  driver: D,
  at: &[&str],
  differs: fn(&D::State, &D::State) -> bool,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) {
  let expectation = RejectionExpectation { at, differs, is_trace_start: default_trace_start, expected_traces: None };
  assert_rejected_with_expectation(name, driver, expectation, replay);
}

/// [`assert_rejected_as_named`] with an explicit trace-start predicate. When
/// `expected_traces` is `Some(count)`, the replay must observe at least
/// `count` trace starts.
pub(crate) fn assert_rejected_as_named_with_start<D: Driver>(
  name: &str,
  driver: D,
  differs: fn(&D::State, &D::State) -> bool,
  is_trace_start: fn(&dyn StepView) -> bool,
  expected_traces: Option<usize>,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) {
  let expectation = RejectionExpectation { at: &[], differs, is_trace_start, expected_traces };
  assert_rejected_with_expectation(name, driver, expectation, replay);
}

pub(super) fn assert_rejected_with_expectation<D: Driver>(
  name: &str,
  driver: D,
  expectation: RejectionExpectation<'_, D::State>,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) {
  if let Err(message) = rejected_with_expectation(name, driver, expectation, replay) {
    panic!("{message}");
  }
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

#[cfg(test)]
mod rejection_test;
