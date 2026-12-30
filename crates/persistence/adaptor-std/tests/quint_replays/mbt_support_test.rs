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

//! Replays Quint walks against each storage driver, naming the first divergence.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, HashMap},
  env,
  ffi::OsStr,
  fmt,
  fs::{self, File},
  hash::Hash,
  io::ErrorKind,
  path::{Path, PathBuf},
  process::{self, Command},
  rc::Rc,
  sync::{Arc, Mutex, OnceLock},
  thread,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Driver, Result as QuintResult};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::Value;

const SEED: &str = "0x739";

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
  /// `ItfRunner` compares the model's state, on the left, with the implementation's.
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

pub(crate) fn replay_cached_entry<D>(cache_prefix: &str, run: &str, driver: D) -> Result<usize, String>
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

fn verdict(run: &str, progress: &Progress, result: QuintResult) -> Result<usize, String> {
  match (result, progress.divergence.take()) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

fn generate_walks(spec: &str, walks: &Walks<'_>) -> Vec<u8> {
  let mut command = Command::new(quint_bin());
  command
    .args(["run", "--mbt", "--verbosity=0"])
    .arg(format!("--max-samples={}", walks.count))
    .arg(format!("--n-traces={}", walks.count))
    .arg(format!("--max-steps={}", walks.steps))
    .arg(format!("--step={}", walks.step));
  let dir = TraceDir::generate(spec, &mut command, "run_{seq}.itf.json");
  // Preserve numeric sequence order so a negative control sees the same first divergence.
  let mut files = BTreeMap::new();
  for entry in fs::read_dir(&dir.0).expect("list walk traces") {
    let name = entry.expect("walk trace entry").file_name().into_string().expect("UTF-8 trace name");
    if let Some(seq) = name.strip_prefix("run_").and_then(|rest| rest.strip_suffix(".itf.json")) {
      let index = seq.parse::<usize>().expect("numeric walk sequence");
      assert!(files.insert(index, name).is_none(), "duplicate walk {index}");
    }
  }
  assert_eq!(files.len(), walks.count, "incomplete walks for {spec} {}: {}", walks.step, dir.output());
  if files.len() == 1 {
    return dir.read(files.values().next().expect("one walk"));
  }
  let mut bundle = br#"{"format":"fraktor-itf-bundle-v1","traces":["#.to_vec();
  for (index, name) in files.values().enumerate() {
    if index > 0 {
      bundle.push(b',');
    }
    bundle.extend_from_slice(&dir.read(name));
  }
  bundle.extend_from_slice(b"]}");
  bundle
}

/// Random walks through one step relation of a spec, from its `init`.
pub(crate) struct Walks<'a> {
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
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => replay_cached_entry(cache_prefix_for(spec), walk_cache_key(walks.step), driver),
    | ReplayMode::Live => {
      type WalkKey = (String, String, String, usize, usize);
      static WALKS: Cache<WalkKey, Vec<u8>> = OnceLock::new();
      let key = (cache_scope(), spec.to_owned(), walks.step.to_owned(), walks.count, walks.steps);
      let bytes = cached_arc(&WALKS, key, || generate_walks(spec, walks));
      let progress = Rc::new(Progress::default());
      let result = ItfRunner::replay_bytes(&bytes, Observed { driver, progress: Rc::clone(&progress) });
      verdict(walks.step, &progress, result)
    },
  }
}

// Evidence belongs to the registered test even when several tests use the same spec.
fn cache_scope() -> String {
  if env::var_os("FRAKTOR_MBT_TRACE_EVIDENCE").is_none_or(|path| path.is_empty()) {
    return String::new();
  }
  env::var("FRAKTOR_MBT_TEST_NAME")
    .ok()
    .map(|name| name.trim().to_owned())
    .filter(|name| !name.is_empty())
    .unwrap_or_else(|| thread::current().name().unwrap_or_default().to_owned())
}

type Cache<K, V> = OnceLock<Mutex<HashMap<K, Arc<OnceLock<Arc<V>>>>>>;

// Release the table lock before invoking Quint so unrelated specs can run concurrently.
fn cached_arc<K: Eq + Hash, V>(cache: &Cache<K, V>, key: K, generate: impl FnOnce() -> V) -> Arc<V> {
  let table = cache.get_or_init(Mutex::default);
  let cell = Arc::clone(table.lock().expect("live trace cache").entry(key).or_default());
  Arc::clone(cell.get_or_init(|| Arc::new(generate())))
}

fn quint_bin() -> &'static str {
  if cfg!(windows) {
    "quint.cmd"
  } else {
    "quint"
  }
}

struct TraceDir(PathBuf);

impl Drop for TraceDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

impl TraceDir {
  fn generate(spec: &str, command: &mut Command, template: &str) -> Self {
    let dir = Self(reserve_temp_dir(&format!("fraktor-mbt-{}", cache_prefix_for(spec))));
    // A regular file captures the final writes even when Node exits with a full pipe.
    let stdout = File::create(dir.0.join("quint.out")).expect("create Quint output");
    let stderr = stdout.try_clone().expect("share Quint output");
    let status = command
      .arg(format!("--seed={SEED}"))
      .arg(format!("--out-itf={}", dir.0.join(template).display()))
      .arg(spec)
      .env_remove("FORCE_COLOR")
      .env("NO_COLOR", "1")
      .stdout(stdout)
      .stderr(stderr)
      .status()
      .expect("run quint");
    assert!(status.success(), "{command:?} failed with {status}:\n{}", dir.output());
    dir
  }

  fn output(&self) -> String {
    String::from_utf8_lossy(&fs::read(self.0.join("quint.out")).expect("read Quint output")).into_owned()
  }

  fn read(&self, file: &str) -> Vec<u8> {
    let path = self.0.join(file);
    fs::read(&path).unwrap_or_else(|error| panic!("missing trace {}: {error}\n{}", path.display(), self.output()))
  }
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
