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

//! Replays Quint traces against each driver, naming the first divergence.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet, HashMap},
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
const FIXED_MAX_SAMPLES: usize = 10_000;
const MUTANT_MAX_SAMPLES: usize = 10_000;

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
    self.progress.action.replace(action_name(step));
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

/// The name of the action of `step`: the `name` that the spec recorded, or else the variant.
pub(crate) fn action_name(step: &dyn StepView) -> String {
  if step.nondet_pick("name").is_some() {
    pick(step, "name")
  } else {
    step.action_taken().to_owned()
  }
}

/// Replays one cached ITF entry over `driver`; a rejection names the step, action, field and
/// values.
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

/// Replays `run` from a specific repository root in cached mode (for tamper/drift verification).
pub(crate) fn replay_cached_in<D>(repo_root: &Path, entry_id: &str, driver: D) -> QuintResult
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  let progress = Rc::new(Progress::default());
  ItfRunner::replay_entry_in(repo_root, entry_id, Observed { driver, progress })
}

/// Asserts that the production code follows each cached run, given with its number of states.
pub(crate) fn replay_cached_runs<D>(cache_prefix: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  assert!(!runs.is_empty(), "no run to replay");
  for (run, states) in runs {
    assert_eq!(replay_cached_entry(cache_prefix, run, driver()), Ok(*states), "{run}");
  }
}

/// Asserts that the production code leaves each cached mutant run with its expected first
/// divergence.
pub(crate) fn assert_rejects_cached_run_mutants<D>(cache_prefix: &str, mutants: &[(&str, &str)], driver: impl Fn() -> D)
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  assert!(!mutants.is_empty(), "no mutant to reject");
  let actual: Vec<_> = mutants.iter().map(|(run, _)| replay_cached_entry(cache_prefix, run, driver())).collect();
  let expected: Vec<_> = mutants.iter().map(|(run, divergence)| Err(format!("{run} {divergence}"))).collect();
  assert_eq!(actual, expected);
}

fn resolve_main(spec: &str) -> Option<String> {
  let stem = Path::new(spec).file_stem().and_then(OsStr::to_str)?;
  let stripped =
    stem.strip_suffix("_contract").or_else(|| stem.strip_suffix("_boundary")).or_else(|| stem.strip_suffix("_impl"))?;
  let source = fs::read_to_string(spec).ok()?;
  let modules: Vec<&str> = source
    .lines()
    .filter_map(|line| {
      let rest = line.trim_start().strip_prefix("module ")?;
      rest.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').next().filter(|name| !name.is_empty())
    })
    .collect();
  if modules.len() > 1 && !modules.contains(&stem) && modules.contains(&stripped) {
    return Some(stripped.to_string());
  }
  None
}

type Traces = BTreeMap<String, Arc<Vec<u8>>>;
type Edits = Vec<(String, String)>;

#[derive(Default)]
struct LiveSpec {
  runs: Mutex<Traces>,
  unexpecting: Mutex<Traces>,
  fixed: OnceLock<()>,
  mutants: Cache<(String, Edits, String, String, String), Vec<u8>>,
}

fn live_spec(spec: &str) -> Arc<LiveSpec> {
  static SPECS: Cache<(String, String), LiveSpec> = OnceLock::new();
  cached_arc(&SPECS, (cache_scope(), spec.to_owned()), LiveSpec::default)
}

// A pooled driver may ask for a subset of the runs while another driver requests all of them.
// Serialize only generation for the same spec and expectation mode. Replay holds no locks.
fn fetch_batched_traces<'a>(spec: &str, cache: &Mutex<Traces>, runs: impl Iterator<Item = &'a str>) -> Traces {
  let requested: BTreeSet<_> = runs.collect();
  let mut traces = cache.lock().expect("named Quint traces");
  let missing: Vec<_> = requested.iter().copied().filter(|run| !traces.contains_key(*run)).collect();
  if !missing.is_empty() {
    let dir = generate_test_traces(spec, &missing);
    for run in missing {
      traces.insert(run.to_owned(), Arc::new(dir.read(&format!("{run}.itf.json"))));
    }
  }
  requested.into_iter().map(|run| (run.to_owned(), Arc::clone(&traces[run]))).collect()
}

fn generate_test_traces(spec: &str, runs: &[&str]) -> TraceDir {
  assert!(!runs.is_empty(), "no run to generate");
  for run in runs {
    assert!(!run.is_empty() && run.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'), "invalid run name {run}");
  }
  let mut command = Command::new(quint_bin());
  command
    .args(["test", "--max-samples=1", "--verbosity=0"])
    .arg(format!("--match=^({})$", runs.join("|")))
    .args(resolve_main(spec).map(|main| format!("--main={main}")));
  TraceDir::generate(spec, &mut command, "{test}.itf.json")
}

fn replay_bytes<D>(run: &str, bytes: &[u8], driver: D) -> Result<usize, String>
where
  D: ReplayDriver,
  D::State: Serialize + DeserializeOwned,
{
  let progress = Rc::new(Progress::default());
  let result = ItfRunner::replay_bytes(bytes, Observed { driver, progress: Rc::clone(&progress) });
  verdict(run, &progress, result)
}

fn verdict(run: &str, progress: &Progress, result: QuintResult) -> Result<usize, String> {
  match (result, progress.divergence.take()) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(divergence)) => Err(format!("{run} {divergence}")),
    | (result, _) => panic!("{run}: the replay stopped without a divergence: {result:?}"),
  }
}

fn cache_prefix_for(spec: &str) -> &str {
  Path::new(spec).file_stem().and_then(OsStr::to_str).expect("UTF-8 spec stem")
}

/// Asserts that the production code follows each run, given with its number of states,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn replay_mbt<D>(spec: &str, runs: &[(&str, usize)], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => replay_cached_runs(cache_prefix_for(spec), runs, driver),
    | ReplayMode::Live => {
      assert!(!runs.is_empty(), "no run to replay");
      let traces = fetch_batched_traces(spec, &live_spec(spec).runs, runs.iter().map(|(run, _)| *run));
      for (run, states) in runs {
        assert_eq!(replay_bytes(run, &traces[*run], driver()), Ok(*states), "{run}");
      }
    },
  }
}

/// Asserts that the production code leaves each run, given with its first divergence,
/// using `FRAKTOR_MBT_MODE` (`cache` or `live`).
pub(crate) fn assert_rejects_run_mutants<D>(spec: &str, mutants: &[(&str, &str)], driver: impl Fn() -> D)
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
  <D as Driver>::State: Serialize + DeserializeOwned,
{
  match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => assert_rejects_cached_run_mutants(cache_prefix_for(spec), mutants, driver),
    | ReplayMode::Live => {
      assert!(!mutants.is_empty(), "no mutant to reject");
      let traces = fetch_batched_traces(spec, &live_spec(spec).runs, mutants.iter().map(|(run, _)| *run));
      let actual: Vec<_> = mutants.iter().map(|(run, _)| replay_bytes(run, &traces[*run], driver())).collect();
      let expected: Vec<_> = mutants.iter().map(|(run, divergence)| Err(format!("{run} {divergence}"))).collect();
      assert_eq!(actual, expected);
    },
  }
}

fn edited(spec: &str, source: &str, name: &str, edits: &[(&str, &str)]) -> String {
  let mut edited = source.to_owned();
  for (before, after) in edits {
    assert_eq!(edited.matches(before).count(), 1, "{name}: `{before}` names one place in {spec}");
    edited = edited.replacen(before, after, 1);
  }
  edited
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
      drop(edited(spec, &source, name, edits));
      let entry_suffix = format!("mutant/{name}");
      let actual = replay_cached_entry(prefix, &entry_suffix, driver()).map_err(|err| {
        err.strip_prefix(&format!("{entry_suffix} ")).map_or(err.clone(), |rest| format!("{run} {rest}"))
      });
      assert_eq!(actual, Err((*diverges).into()), "{name}");
    }
    return;
  }
  let live = live_spec(spec);
  live.fixed.get_or_init(|| {
    let fixed = SpecCopy::new(spec, "fixed", &source);
    assert_eq!(fixed.violation("invariant", FIXED_MAX_SAMPLES), None, "the invariant holds without a mutation");
  });
  let unexpecting = SpecCopy::new(spec, "fixed", &without_expects(&source));
  let traces = fetch_batched_traces(unexpecting.path(), &live.unexpecting, mutants.iter().map(|m| m.run));
  for Mutant { name, run, edits, violates: (term, action), diverges } in mutants {
    let unmutated = replay_bytes(run, &traces[*run], driver());
    assert!(unmutated.is_ok(), "{name}: {run} diverges without the mutation: {unmutated:?}");
    let edited = edited(spec, &source, name, edits);
    let changes = edits.iter().map(|&(before, after)| (before.to_owned(), after.to_owned())).collect();
    let key = ((*name).to_owned(), changes, (*term).to_owned(), (*action).to_owned(), (*run).to_owned());
    let trace = cached_arc(&live.mutants, key, || {
      let broken = SpecCopy::new(spec, name, &edited);
      let by_invariant =
        broken.violation("invariant", MUTANT_MAX_SAMPLES).unwrap_or_else(|| panic!("{name}: the invariant holds"));
      let by_term = broken.violation(term, MUTANT_MAX_SAMPLES).unwrap_or_else(|| panic!("{name}: {term} holds"));
      assert_eq!(by_term.last().expect("a state")["mbt::actionTaken"], **action, "{name}: {term}");
      assert_eq!(by_term, by_invariant, "{name}: {term} and the invariant fail on the same trace");
      let replayed = SpecCopy::new(spec, name, &without_expects(&edited));
      generate_test_traces(replayed.path(), &[run]).read(&format!("{run}.itf.json"))
    });
    assert_eq!(replay_bytes(run, &trace, driver()), Err((*diverges).into()), "{name}");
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
    let source = copy_imports(source, Path::new(spec).parent().expect("a spec directory"), &dir);
    let copy = Self { spec: dir.join(file), dir };
    fs::write(&copy.spec, source).expect("write the spec");
    copy
  }

  fn path(&self) -> &str {
    self.spec.to_str().expect("a UTF-8 temporary path")
  }

  /// The states of a trace that breaks `invariant`, or `None` when no sample breaks it.
  fn violation(&self, invariant: &str, max_samples: usize) -> Option<Vec<Value>> {
    let itf = self.dir.join(format!("{invariant}.itf.json"));
    // Quint exits right after printing, and Node then drops what a full pipe has not taken yet. A
    // regular file takes every write at once.
    let printed = self.dir.join(format!("{invariant}.out"));
    let stdout = File::create(&printed).expect("create the file for quint's output");
    let stderr = stdout.try_clone().expect("share the file for quint's output");
    let status = Command::new(quint_bin())
      .args(["run", "--mbt", "--max-steps=20", "--verbosity=1"])
      .arg(format!("--max-samples={max_samples}"))
      .arg(format!("--seed={SEED}"))
      .arg(format!("--invariant={invariant}"))
      .arg(format!("--out-itf={}", itf.display()))
      .args(resolve_main(self.path()).map(|main| format!("--main={main}")))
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
