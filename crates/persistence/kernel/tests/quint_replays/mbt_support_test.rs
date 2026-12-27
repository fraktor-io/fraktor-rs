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
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as Replay, RunConfig, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::Value;

const SEED: &str = "0x739";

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
  steps: Cell<usize>,
  action: RefCell<String>,
  divergence: RefCell<Option<String>>,
}

struct Observed<D> {
  driver: D,
  progress: Rc<Progress>,
}

#[derive(Debug)]
struct ObservedState<S> {
  state: S,
  progress: Option<Rc<Progress>>,
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for ObservedState<S> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    S::deserialize(deserializer).map(|state| Self { state, progress: None })
  }
}

impl fmt::Debug for Progress {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "step {} {}", self.steps.get(), self.action.borrow())
  }
}

impl<S: Serialize> PartialEq for ObservedState<S> {
  /// `quint-connect` compares the model's state, on the left, with the implementation's.
  fn eq(&self, implementation: &Self) -> bool {
    let progress = implementation.progress.as_ref().expect("the implementation's state is on the right");
    let model = serde_json::to_value(&self.state).expect("model state");
    let actual = serde_json::to_value(&implementation.state).expect("implementation state");
    let Err(difference) = compare(&model, &actual) else {
      return true;
    };
    let step = progress.steps.get() - 1;
    *progress.divergence.borrow_mut() = Some(format!("step {step} {}.{difference}", progress.action.borrow()));
    false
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

impl<D> State<Observed<D>> for ObservedState<D::State>
where
  D: Driver,
  D::State: Serialize + DeserializeOwned,
{
  fn from_driver(observed: &Observed<D>) -> QuintResult<Self> {
    Ok(Self { state: D::State::from_driver(&observed.driver)?, progress: Some(Rc::clone(&observed.progress)) })
  }
}

impl<D> Driver for Observed<D>
where
  D: Driver,
  D::State: Serialize + DeserializeOwned,
{
  type State = ObservedState<D::State>;

  fn step(&mut self, step: &Step) -> QuintResult {
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(step.action_taken.clone());
    self.driver.step(step)
  }

  fn config() -> Config {
    D::config()
  }
}

impl<D> ReplayDriver for Observed<D>
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  type State = ObservedState<D::State>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(step.action_taken().to_owned());
    self.driver.step(step)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(ObservedState { state: self.driver.observe_state()?, progress: Some(Rc::clone(&self.progress)) })
  }

  fn config() -> ReplayConfig {
    D::config()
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

fn walk_cache_key(step: &str) -> &str {
  step.strip_prefix("any { settledStep, ").and_then(|rest| rest.strip_suffix(" }")).unwrap_or(step)
}

fn replay_cached_entry<D>(cache_prefix: &str, run: &str, driver: D) -> Result<usize, String>
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  let progress = Rc::new(Progress::default());
  let observed = Observed { driver, progress: Rc::clone(&progress) };
  let entry_id = format!("{cache_prefix}/{run}");
  let result = ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, observed);
  verdict(run, &progress, result)
}

/// Replays `run` of `spec` over `driver`; a rejection names the step, action, field and values.
fn replay<D>(spec: &str, run: &str, driver: D) -> Result<usize, String>
where
  D: Driver,
  D::State: Serialize + DeserializeOwned,
{
  let progress = Rc::new(Progress::default());
  let config = Replay {
    test_name: run.into(),
    gen_config: TestConfig { spec: spec.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  };
  let result = run_test(Observed { driver, progress: Rc::clone(&progress) }, config);
  verdict(run, &progress, result)
}

fn verdict(run: &str, progress: &Progress, result: QuintResult) -> Result<usize, String> {
  match (result, progress.divergence.take()) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

/// Random walks through one step relation of a spec, from its `init`.
pub(crate) struct Walks<'a> {
  /// What a copy of the spec reads differently.
  pub(crate) edits: &'a [(&'a str, &'a str)],
  /// An action, or an expression of actions.
  pub(crate) step: &'a str,
  pub(crate) count: usize,
  pub(crate) steps: usize,
}

/// Replays `walks` over `driver` and returns their number of states, or the first divergence,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn run_mbt<D>(spec: &str, walks: &Walks<'_>, driver: D) -> Result<usize, String>
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  let source = fs::read_to_string(spec).expect("read the spec");
  let rewritten = edited(spec, &source, walks.edits);
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      drop(rewritten);
      replay_cached_entry(cache_prefix_for(spec), walk_cache_key(walks.step), driver)
    },
    | ReplayMode::Live => {
      let copy = SpecCopy::new(spec, "walks", &rewritten);
      let progress = Rc::new(Progress::default());
      let config = Replay {
        test_name: walks.step.into(),
        gen_config: RunConfig {
          spec: copy.path().into(),
          main: None,
          init: None,
          step: Some(walks.step.into()),
          max_samples: Some(walks.count),
          max_steps: Some(walks.steps),
          seed: SEED.into(),
        },
      };
      let result = run_test(Observed { driver, progress: Rc::clone(&progress) }, config);
      verdict(walks.step, &progress, result)
    },
  }
}

/// `source` of `spec` with each of `edits` made, which has to name one place.
fn edited(spec: &str, source: &str, edits: &[(&str, &str)]) -> String {
  edits.iter().fold(source.to_owned(), |edited, (before, after)| {
    assert_eq!(edited.matches(before).count(), 1, "`{before}` names one place in {spec}");
    edited.replacen(before, after, 1)
  })
}

/// Asserts that the production code follows each run, given with its number of states,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn replay_mbt<D>(spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  assert!(!runs.is_empty(), "no run to replay");
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let prefix = cache_prefix_for(spec);
      for (run, states) in runs {
        assert_eq!(replay_cached_entry(prefix, run, driver()), Ok(*states), "{run}");
      }
    },
    | ReplayMode::Live => {
      for (run, states) in runs {
        assert_eq!(replay(spec, run, driver()), Ok(*states), "{run}");
      }
    },
  }
}

/// Checks the first divergence of each broken run declared directly in the spec.
pub(crate) fn assert_rejects_run_mutants<D>(spec: &str, cases: &[(&str, &str)], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  assert!(!cases.is_empty(), "no negative control run to reject");
  let mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE");
  for (run, difference) in cases {
    let result = match mode {
      | ReplayMode::Cache => replay_cached_entry(cache_prefix_for(spec), run, driver()),
      | ReplayMode::Live => replay(spec, run, driver()),
    };
    assert_eq!(result, Err(format!("{run} {difference}")), "{run}");
  }
}

/// Asserts that each mutant breaks its invariant term and that the production code rejects its run,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn assert_rejects_mutants<D>(spec: &str, mutants: &[Mutant<'_>], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  assert!(!mutants.is_empty(), "no mutant to reject");
  let source = fs::read_to_string(spec).expect("read the spec");
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let prefix = cache_prefix_for(spec);
    for Mutant { name, run, edits, diverges, .. } in mutants {
      drop(edited(spec, &source, edits));
      let entry_suffix = format!("mutant/{name}");
      let actual = replay_cached_entry(prefix, &entry_suffix, driver()).map_err(|err| {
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
    let unmutated = replay(unexpecting.path(), run, driver());
    assert!(unmutated.is_ok(), "{name}: {run} diverges without the mutation: {unmutated:?}");
    let edited = edited(spec, &source, edits);
    let broken = SpecCopy::new(spec, name, &edited);
    let by_invariant = broken.violation("invariant").unwrap_or_else(|| panic!("{name}: the invariant holds"));
    let by_term = broken.violation(term).unwrap_or_else(|| panic!("{name}: {term} holds"));
    assert_eq!(by_term.last().expect("a state")["mbt::actionTaken"], **action, "{name}: {term}");
    assert_eq!(by_term, by_invariant, "{name}: {term} and the invariant fail on the same trace");
    let replayed = SpecCopy::new(spec, name, &without_expects(&edited));
    assert_eq!(replay(replayed.path(), run, driver()), Err((*diverges).into()), "{name}");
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
