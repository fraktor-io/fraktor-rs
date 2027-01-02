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

//! Replays the named runs of a spec from the ITF cache, or from the Quint CLI, and names the first divergence.

use std::{
  cell::RefCell,
  env,
  ffi::OsStr,
  fs,
  path::{Path, PathBuf},
  process::{self, Command},
  rc::Rc,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::Result as ReplayResult;
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// The seed of the entries in the ITF cache.
const SEED: &str = "0x739";

#[derive(Debug, Default)]
struct Log {
  steps: usize,
  action: String,
  divergence: Option<String>,
}

/// A state of the model, or one of the production code with the log of its replay.
#[derive(Debug)]
struct Compared<S> {
  state: S,
  log: Option<Rc<RefCell<Log>>>,
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for Compared<S> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    S::deserialize(deserializer).map(|state| Self { state, log: None })
  }
}

impl<S: Serialize> PartialEq for Compared<S> {
  /// `ItfRunner` compares the state of the model, on the left, with the one of the production code.
  fn eq(&self, production: &Self) -> bool {
    let fields = |side: &Self| serde_json::to_value(&side.state).expect("a state");
    let difference = first_difference(&fields(self), &fields(production));
    if let Some(difference) = &difference {
      let mut log = production.log.as_ref().expect("the production code is on the right").borrow_mut();
      log.divergence = Some(format!("step {} {}.{difference}", log.steps - 1, log.action));
    }
    difference.is_none()
  }
}

fn first_difference(model: &Value, production: &Value) -> Option<String> {
  let mut fields = model.as_object().expect("a state with named fields").iter();
  let (field, want) = fields.find(|(field, want)| production[field.as_str()] != **want)?;
  Some(format!("{field}: expected {want}, got {}", production[field.as_str()]))
}

struct Watched<D> {
  driver: D,
  log: Rc<RefCell<Log>>,
}

impl<D: ReplayDriver> ReplayDriver for Watched<D>
where
  D::State: Serialize + DeserializeOwned,
{
  type State = Compared<D::State>;

  fn config() -> ReplayConfig {
    D::config()
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let mut log = self.log.borrow_mut();
    log.steps += 1;
    step.action_taken().clone_into(&mut log.action);
    self.driver.step(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared { state: self.driver.observe_state()?, log: Some(Rc::clone(&self.log)) })
  }
}

/// The argument `name` that the spec recorded for the action of `step`.
pub(crate) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} records {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{name}: {error}"))
}

/// Asserts that the production code follows each run, given with its number of states.
pub(crate) fn replay_mbt<D: ReplayDriver>(spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D::State: Serialize + DeserializeOwned,
{
  assert_follows_runs(mode_from_env(), spec, runs, driver);
}

/// [`replay_mbt`] on the cached traces in every mode, for a plain `cargo test`.
pub(crate) fn replay_cached_runs<D: ReplayDriver>(spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D::State: Serialize + DeserializeOwned,
{
  assert_follows_runs(ReplayMode::Cache, spec, runs, driver);
}

/// Asserts that the production code leaves each run, given with its first divergence.
pub(crate) fn assert_rejects_run_mutants<D: ReplayDriver>(spec: &str, mutants: &[(&str, &str)], driver: impl Fn() -> D)
where
  D::State: Serialize + DeserializeOwned,
{
  assert_leaves_mutants(mode_from_env(), spec, mutants, driver);
}

/// [`assert_rejects_run_mutants`] on the cached traces in every mode, for a plain `cargo test`.
pub(crate) fn assert_rejects_cached_mutants<D: ReplayDriver>(
  spec: &str,
  mutants: &[(&str, &str)],
  driver: impl Fn() -> D,
) where
  D::State: Serialize + DeserializeOwned,
{
  assert_leaves_mutants(ReplayMode::Cache, spec, mutants, driver);
}

fn mode_from_env() -> ReplayMode {
  ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE")
}

fn assert_follows_runs<D: ReplayDriver>(mode: ReplayMode, spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D::State: Serialize + DeserializeOwned,
{
  let names: Vec<_> = runs.iter().map(|(run, _)| *run).collect();
  let expected: Vec<_> = runs.iter().map(|(_, states)| Ok(*states)).collect();
  assert_eq!(replay_runs(mode, spec, &names, driver), expected);
}

fn assert_leaves_mutants<D: ReplayDriver>(
  mode: ReplayMode,
  spec: &str,
  mutants: &[(&str, &str)],
  driver: impl Fn() -> D,
) where
  D::State: Serialize + DeserializeOwned,
{
  let names: Vec<_> = mutants.iter().map(|(run, _)| *run).collect();
  let expected: Vec<_> = mutants.iter().map(|(_, divergence)| Err((*divergence).to_owned())).collect();
  assert_eq!(replay_runs(mode, spec, &names, driver), expected);
}

/// Replays `runs` of `spec`. Returns the number of states of each run, or its first divergence.
fn replay_runs<D: ReplayDriver>(
  mode: ReplayMode,
  spec: &str,
  runs: &[&str],
  driver: impl Fn() -> D,
) -> Vec<Result<usize, String>>
where
  D::State: Serialize + DeserializeOwned,
{
  assert!(!runs.is_empty(), "no run to replay");
  let module = Path::new(spec).file_stem().and_then(OsStr::to_str).expect("the name of a spec");
  let traces = match mode {
    | ReplayMode::Cache => None,
    | ReplayMode::Live => Some(TraceDir::generate(spec, module, runs)),
  };
  let replay = |run: &&str| {
    let log = Rc::new(RefCell::new(Log::default()));
    let watched = Watched { driver: driver(), log: Rc::clone(&log) };
    let verdict = match &traces {
      | None => ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{module}/{run}"), watched),
      | Some(traces) => ItfRunner::replay_bytes(&traces.read(run), watched),
    };
    let mut log = log.borrow_mut();
    match (verdict, log.divergence.take()) {
      | (Ok(()), None) => Ok(log.steps),
      | (Err(_), Some(divergence)) => Err(divergence),
      | (verdict, _) => panic!("{run}: the replay stopped without a divergence: {verdict:?}"),
    }
  };
  runs.iter().map(replay).collect()
}

/// A directory for the traces of one test.
struct TraceDir(PathBuf);

impl Drop for TraceDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

impl TraceDir {
  /// Lets Quint write the trace of every run.
  fn generate(spec: &str, module: &str, runs: &[&str]) -> Self {
    let dir = env::temp_dir().join(format!("fraktor-{module}-{}-{}", process::id(), runs[0]));
    fs::create_dir(&dir).unwrap_or_else(|error| panic!("create {}: {error}", dir.display()));
    let dir = Self(dir);
    let output = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .args(["test", spec, "--max-samples=1", "--verbosity=0"])
      .arg(format!("--seed={SEED}"))
      .arg(format!("--match=^({})$", runs.join("|")))
      .arg(format!("--out-itf={}", dir.0.join("{test}.itf.json").display()))
      .output()
      .expect("run quint");
    assert!(output.status.success(), "{}: {}", output.status, String::from_utf8_lossy(&output.stderr));
    dir
  }

  fn read(&self, run: &str) -> Vec<u8> {
    fs::read(self.0.join(format!("{run}.itf.json"))).unwrap_or_else(|error| panic!("the trace of {run}: {error}"))
  }
}
