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

//! Replays named Quint runs and their mutants through `quint-connect`, naming the first divergence.

use std::{
  cell::{Cell, RefCell},
  env,
  ffi::OsStr,
  fmt,
  fs::{self, File},
  io::ErrorKind,
  path::{Path, PathBuf},
  process::{self, Command},
  rc::Rc,
  time::{Duration, Instant},
};

use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as Replay, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::Value;

const SEED: &str = "0x739";
/// How long the implementation gets for one step. Only a replay with an unexpected outcome takes that long.
const STEP_LIMIT: Duration = Duration::from_secs(10);
/// How long the implementation is watched while a part of it has to wait. A slow machine cannot fail a replay here.
const WATCH: Duration = Duration::from_millis(100);

/// A spec with `edits` applied, whose `run` the production code must leave as `diverges` says.
pub(crate) struct Mutant<'a> {
  pub(crate) name: &'a str,
  pub(crate) run: &'a str,
  pub(crate) edits: &'a [(&'a str, &'a str)],
  /// The invariant term that the mutated spec breaks, and the action that breaks it.
  pub(crate) violates: (&'a str, &'a str),
  pub(crate) diverges: &'a str,
}

#[derive(Default)]
struct Progress {
  /// The divergence that a mutant has to cause.
  expected: Option<String>,
  steps: Cell<usize>,
  action: RefCell<String>,
  divergence: RefCell<Option<String>>,
}

/// A driver whose implementation has threads of its own, so that it is not done when `step` returns.
pub(crate) trait Threaded: Driver + ReplayDriver<State = <Self as Driver>::State> {
  /// Takes in what the implementation does within a moment.
  fn observe(&mut self);

  /// Whether a part of the implementation has to wait for a later step.
  fn has_to_wait(&self) -> bool;
}

struct Observed<D> {
  driver: Rc<RefCell<D>>,
  progress: Rc<Progress>,
}

/// The two sides of a comparison.
enum ObservedState<D: Driver> {
  Model(D::State),
  Implementation(Observed<D>),
}

impl<'de, D: Driver> Deserialize<'de> for ObservedState<D> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    D::State::deserialize(deserializer).map(Self::Model)
  }
}

impl<D: Driver> fmt::Debug for ObservedState<D> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(state) => state.fmt(f),
      | Self::Implementation(observed) => D::State::from_driver(&observed.driver.borrow()).fmt(f),
    }
  }
}

impl fmt::Debug for Progress {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "step {} {}", self.steps.get(), self.action.borrow())
  }
}

impl<D> PartialEq for ObservedState<D>
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  /// `quint-connect` compares the model's state, on the left, with the implementation's.
  ///
  /// The outcome counts once it is the one that the test expects for this step, so no fixed time decides it.
  fn eq(&self, implementation: &Self) -> bool {
    let (Self::Model(model), Self::Implementation(Observed { driver, progress })) = (self, implementation) else {
      panic!("the implementation's state is on the right");
    };
    let model = serde_json::to_value(model).expect("model state");
    let step = format!("step {} {}.", progress.steps.get() - 1, progress.action.borrow());
    let divergence = |driver: &D| {
      let state = <D as Driver>::State::from_driver(driver).expect("implementation state");
      let difference = compare(&model, &serde_json::to_value(state).expect("implementation state")).err()?;
      Some(format!("{step}{difference}"))
    };
    let expected = progress.expected.clone().filter(|expected| expected.starts_with(&step));
    let mut driver = driver.borrow_mut();
    let started = Instant::now();
    while divergence(&driver) != expected && started.elapsed() < dilated(STEP_LIMIT) {
      driver.observe();
    }
    let started = Instant::now();
    while driver.has_to_wait() && started.elapsed() < dilated(WATCH) {
      driver.observe();
    }
    *progress.divergence.borrow_mut() = divergence(&driver);
    progress.divergence.borrow().is_none()
  }
}

/// Names the first field of the model's state that the implementation's state does not have.
pub(crate) fn compare(model: &Value, implementation: &Value) -> Result<(), String> {
  for (field, want) in model.as_object().expect("a state with named fields") {
    let got = implementation.get(field);
    if got != Some(want) {
      let got = got.map_or_else(|| "no field".into(), Value::to_string);
      return Err(format!("{field}: expected {want}, got {got}"));
    }
  }
  Ok(())
}

impl<D> State<Observed<D>> for ObservedState<D>
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  fn from_driver(Observed { driver, progress }: &Observed<D>) -> QuintResult<Self> {
    Ok(Self::Implementation(Observed { driver: Rc::clone(driver), progress: Rc::clone(progress) }))
  }
}

impl<D> Driver for Observed<D>
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  type State = ObservedState<D>;

  fn step(&mut self, step: &Step) -> QuintResult {
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(step.action_taken.clone());
    Driver::step(&mut *self.driver.borrow_mut(), step)
  }

  fn config() -> Config {
    <D as Driver>::config()
  }
}

impl<D> ReplayDriver for Observed<D>
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  type State = ObservedState<D>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(step.action_taken().to_owned());
    ReplayDriver::step(&mut *self.driver.borrow_mut(), step)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(ObservedState::Implementation(Self { driver: Rc::clone(&self.driver), progress: Rc::clone(&self.progress) }))
  }

  fn config() -> ReplayConfig {
    <D as ReplayDriver>::config()
  }
}

/// The argument `name` that the spec recorded for the action of `step`.
pub(crate) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} records {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{}.{name}: {error}", step.action_taken()))
}

fn cache_prefix_for(spec: &str) -> &str {
  Path::new(spec).file_stem().and_then(OsStr::to_str).expect("UTF-8 spec stem")
}

fn replay_cached_entry<D>(cache_prefix: &str, run: &str, driver: D, diverges: Option<&str>) -> Result<usize, String>
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  let expected = diverges.map(|diverges| diverges.trim_start_matches(run).trim_start().to_owned());
  let progress = Rc::new(Progress { expected, ..Progress::default() });
  let driver = Rc::new(RefCell::new(driver));
  let entry_id = format!("{cache_prefix}/{run}");
  let result = ItfRunner::replay_entry(
    Path::new(env!("CARGO_MANIFEST_DIR")),
    &entry_id,
    Observed { driver, progress: Rc::clone(&progress) },
  );
  let divergence = progress.divergence.take();
  match (result, divergence) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

/// Replays `run` of `spec` over `driver`; a rejection names the step, action, field and values.
/// A test that expects one gives it as `diverges`.
fn replay<D>(spec: &str, run: &str, driver: D, diverges: Option<&str>) -> Result<usize, String>
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  let expected = diverges.map(|diverges| diverges.trim_start_matches(run).trim_start().to_owned());
  let progress = Rc::new(Progress { expected, ..Progress::default() });
  let config = Replay {
    test_name: run.into(),
    gen_config: TestConfig { spec: spec.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  };
  let driver = Rc::new(RefCell::new(driver));
  let result = run_test(Observed { driver, progress: Rc::clone(&progress) }, config);
  let divergence = progress.divergence.take();
  match (result, divergence) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

/// Asserts that the production code follows each run, given with its number of states,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn replay_mbt<D>(spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  assert!(!runs.is_empty(), "no run to replay");
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let prefix = cache_prefix_for(spec);
      for (run, states) in runs {
        assert_eq!(replay_cached_entry(prefix, run, driver(), None), Ok(*states), "{run}");
      }
    },
    | ReplayMode::Live => {
      for (run, states) in runs {
        assert_eq!(replay(spec, run, driver(), None), Ok(*states), "{run}");
      }
    },
  }
}

/// Asserts that each mutant breaks its invariant term and that the production code rejects its run,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn assert_rejects_mutants<D>(spec: &str, mutants: &[Mutant<'_>], driver: impl Fn() -> D)
where
  D: Threaded,
  <D as Driver>::State: Serialize,
{
  assert!(!mutants.is_empty(), "no mutant to reject");
  let source = fs::read_to_string(spec).expect("read the spec");
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let prefix = cache_prefix_for(spec);
    for Mutant { name, run, edits, diverges, .. } in mutants {
      let mut edited = source.clone();
      for (before, after) in *edits {
        assert_eq!(edited.matches(before).count(), 1, "{name}: `{before}` names one place in {spec}");
        edited = edited.replacen(before, after, 1);
      }
      let entry_suffix = format!("mutant/{name}");
      let expected_step = diverges.trim_start_matches(run).trim_start();
      let actual = replay_cached_entry(prefix, &entry_suffix, driver(), Some(expected_step)).map_err(|err| {
        err.strip_prefix(&format!("{entry_suffix} ")).map_or(err.clone(), |rest| format!("{run} {rest}"))
      });
      assert_eq!(actual, Err((*diverges).into()), "{name}");
    }
    return;
  }
  let fixed = SpecCopy::new(spec, "fixed", &source);
  assert_eq!(fixed.violation("invariant"), None, "the invariant holds without a mutation");
  let unexpecting = SpecCopy::new(spec, "fixed", &without_expects(&source));
  for Mutant { name, run, edits, violates: (term, action), diverges } in mutants {
    let unmutated = replay(unexpecting.path(), run, driver(), None);
    assert!(unmutated.is_ok(), "{name}: {run} diverges without the mutation: {unmutated:?}");
    let mut edited = source.clone();
    for (before, after) in *edits {
      assert_eq!(edited.matches(before).count(), 1, "{name}: `{before}` names one place in {spec}");
      edited = edited.replacen(before, after, 1);
    }
    let broken = SpecCopy::new(spec, name, &edited);
    let by_invariant = broken.violation("invariant").unwrap_or_else(|| panic!("{name}: the invariant holds"));
    let by_term = broken.violation(term).unwrap_or_else(|| panic!("{name}: {term} holds"));
    assert_eq!(by_term.last().expect("a state")["mbt::actionTaken"], **action, "{name}: {term}");
    assert_eq!(by_term, by_invariant, "{name}: {term} and the invariant fail on the same trace");
    let replayed = SpecCopy::new(spec, name, &without_expects(&edited));
    assert_eq!(replay(replayed.path(), run, driver(), Some(diverges)), Err((*diverges).into()), "{name}");
  }
}

/// `source` without the `.expect(...)` of its runs. A mutant breaks what the runs expect, and
/// `quint test` writes no trace for a run that fails.
fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let close = rest[at..].find(|c| {
      depth = depth + usize::from(c == '(') - usize::from(c == ')');
      c == ')' && depth == 0
    });
    rest = &rest[at + close.expect("a closed expectation") + 1..];
  }
  kept + rest
}

/// Creates a new directory, passing over one that a killed run with the same process ID left.
fn reserve_temp_dir(prefix: &str) -> PathBuf {
  let mut attempt = 0_u32;
  loop {
    let dir = env::temp_dir().join(format!("{prefix}-{}-{attempt}", process::id()));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

/// A copy of a spec in a temporary directory of its own.
struct SpecCopy {
  dir: PathBuf,
  spec: PathBuf,
}

impl SpecCopy {
  fn new(spec: &str, name: &str, source: &str) -> Self {
    let file = Path::new(spec).file_name().expect("a spec file");
    let stem = Path::new(file).file_stem().expect("a spec name").to_string_lossy();
    let dir = reserve_temp_dir(&format!("fraktor-mbt-{stem}-{name}"));
    let copy = Self { spec: dir.join(file), dir };
    fs::write(&copy.spec, source).expect("write the spec");
    copy
  }

  fn path(&self) -> &str {
    self.spec.to_str().expect("a UTF-8 temporary path")
  }

  /// The states of a trace that breaks `invariant`, or `None` when no sample breaks it.
  fn violation(&self, invariant: &str) -> Option<Vec<Value>> {
    let itf = self.dir.join(format!("{invariant}.itf.json"));
    // Quint exits right after printing, and Node then drops what a full pipe has not taken yet. A
    // regular file takes every write at once.
    let printed = self.dir.join(format!("{invariant}.out"));
    let stdout = File::create(&printed).expect("create the file for quint's output");
    let stderr = stdout.try_clone().expect("share the file for quint's output");
    let status = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
      .args(["run", "--mbt", "--max-steps=20", "--max-samples=10000"])
      .arg(format!("--seed={SEED}"))
      .arg(format!("--invariant={invariant}"))
      .arg(format!("--out-itf={}", itf.display()))
      .arg(&self.spec)
      .env_remove("FORCE_COLOR")
      .env("NO_COLOR", "1")
      .stdout(stdout)
      .stderr(stderr)
      .status()
      .expect("run quint");
    let text = fs::read(&printed).expect("read quint's output");
    let text = String::from_utf8_lossy(&text);
    let ended = format!("quint run --invariant={invariant} ended with {status}, stdout and stderr:\n{text}");
    if status.success() && text.contains("[ok]") {
      return None;
    }
    assert!(text.contains("[violation]"), "no result: {ended}");
    let trace = fs::read(&itf).unwrap_or_else(|error| panic!("no trace: {error}: {ended}"));
    let trace: Value = serde_json::from_slice(&trace).unwrap_or_else(|error| panic!("no ITF trace: {error}: {ended}"));
    Some(trace["states"].as_array().expect("states").clone())
  }
}

impl Drop for SpecCopy {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.dir));
  }
}
