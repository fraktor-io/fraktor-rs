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

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

fn fresh_random_seed() -> String {
  let seed = (RandomState::new().hash_one(0_u64) & 0xffff_ffff) as u32;
  format!("0x{seed:x}")
}

/// Returns the seed of a replay: the test's own, unless `QUINT_SEED` names
/// one (see the module's documentation).
pub(crate) fn resolve_seed(default_seed: &str) -> String {
  match env::var("QUINT_SEED") {
    | Ok(value) if value.eq_ignore_ascii_case("random") => fresh_random_seed(),
    | Ok(value) if !value.is_empty() => value,
    | _ => default_seed.to_string(),
  }
}

fn resolve_main(spec: &str, main: Option<&str>) -> Option<String> {
  if let Some(m) = main {
    return Some(m.to_string());
  }
  let stem = Path::new(spec).file_stem().and_then(|s| s.to_str())?;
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

fn relative_path_between(from_dir: &Path, to_path: &Path) -> Option<String> {
  let from_components: Vec<_> = from_dir.components().collect();
  let to_components: Vec<_> = to_path.components().collect();
  let common = from_components.iter().zip(&to_components).take_while(|(a, b)| a == b).count();
  if common == 0 {
    return None;
  }
  let mut rel = PathBuf::new();
  for _ in common..from_components.len() {
    rel.push("..");
  }
  for comp in &to_components[common..] {
    rel.push(comp.as_os_str());
  }
  let s = rel.to_str()?.replace('\\', "/");
  if s.starts_with("../") || s.starts_with("./") {
    Some(s)
  } else {
    Some(format!("./{s}"))
  }
}

fn rewrite_relative_imports(source: &str, spec_dir: &Path, target_dir: &Path) -> String {
  let mut next_copy_id = 0_usize;
  rewrite_relative_imports_inner(source, spec_dir, target_dir, &mut next_copy_id)
}

fn rewrite_relative_imports_inner(
  source: &str,
  spec_dir: &Path,
  target_dir: &Path,
  next_copy_id: &mut usize,
) -> String {
  let target_canon = fs::canonicalize(target_dir).unwrap_or_else(|_| target_dir.to_path_buf());
  let mut out = String::with_capacity(source.len());
  for line in source.split_inclusive('\n') {
    let rewritten = line
      .split("from \"")
      .nth(1)
      .and_then(|rest| rest.split('"').next())
      .filter(|rel| rel.starts_with("./") || rel.starts_with("../"))
      .and_then(|rel| {
        let with_ext = if rel.ends_with(".qnt") { rel.to_string() } else { format!("{rel}.qnt") };
        let canon = fs::canonicalize(spec_dir.join(&with_ext)).ok()?;
        let rel_no_ext = if let Some(rel_new) = relative_path_between(&target_canon, &canon) {
          rel_new.strip_suffix(".qnt").unwrap_or(&rel_new).to_string()
        } else {
          // Cross-root fallback (e.g. different drives on Windows): materialize a local copy
          // next to the mutant and recursively rewrite its own relative imports.
          let copy_stem = format!("__import_{}", *next_copy_id);
          *next_copy_id += 1;
          let imported_source = fs::read_to_string(&canon).ok()?;
          let imported_dir = canon.parent().unwrap_or(spec_dir);
          let rewritten_import =
            rewrite_relative_imports_inner(&imported_source, imported_dir, target_dir, next_copy_id);
          fs::write(target_dir.join(format!("{copy_stem}.qnt")), rewritten_import).ok()?;
          format!("./{copy_stem}")
        };
        Some(line.replacen(&format!("from \"{rel}\""), &format!("from \"{rel_no_ext}\""), 1))
      });
    match rewritten {
      | Some(replaced) => out.push_str(&replaced),
      | None => out.push_str(line),
    }
  }
  out
}

pub(crate) fn named_mbt_config(spec: &str, run: &str, seed: &str) -> Config<TestConfig> {
  Config {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: spec.to_string(),
      main: resolve_main(spec, None),
      test: run.to_string(),
      max_samples: Some(1),
      seed: seed.to_string(),
    },
  }
}

pub(crate) fn run_mbt<D>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  if let Err(err) = replay_mbt(test_name, spec, main, &resolve_seed(default_seed), max_samples, max_steps, driver) {
    panic!("{err:#}");
  }
}

/// Replays traces of `spec` from `seed` and answers the outcome, so that a
/// negative control can expect the replay to fail.
pub(crate) fn replay_mbt<D>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  replay_mbt_in(
    ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"),
    test_name,
    spec,
    main,
    (seed, max_samples, max_steps),
    driver,
  )
}

/// [`replay_mbt`] in `mode`, whatever `FRAKTOR_MBT_MODE` names. A test that
/// needs no quint CLI takes the traces of the ITF cache this way.
pub(crate) fn replay_mbt_in<D>(
  mode: ReplayMode,
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  (seed, max_samples, max_steps): (&str, usize, usize),
  driver: D,
) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: resolve_main(spec, main),
      init: None,
      step: None,
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: seed.to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver)
  } else {
    run_test(driver, config)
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

/// A copy of a spec whose broken init breaks the contract, with
/// `invariant contractKept =` rewritten to `val contractKept =`. `quint run`
/// checks each `invariant` declaration by itself and writes no trace for a
/// violation, which leaves a negative control without a trace to reject. The
/// copy keeps the file name of the spec, which names it in the ITF cache and
/// in the trace evidence, and is removed on drop.
pub(crate) struct UncheckedSpec {
  _dir: TempDir,
  path: String,
}

impl UncheckedSpec {
  pub(crate) fn new(spec: &str) -> Self {
    let checked = "invariant contractKept =";
    let source = fs::read_to_string(spec).expect("read the spec");
    assert_eq!(source.matches(checked).count(), 1, "{spec} declares its contract once");
    let spec_dir = Path::new(spec).parent().expect("a spec directory");
    let file = Path::new(spec).file_name().expect("a spec file");
    let dir = TempDir::new("fraktor-unchecked-spec");
    let unchecked = rewrite_relative_imports(&source.replacen(checked, "val contractKept =", 1), spec_dir, dir.path());
    let path = dir.path().join(file);
    fs::write(&path, unchecked).expect("write the unchecked spec");
    Self { path: path.to_str().expect("a UTF-8 temporary path").to_string(), _dir: dir }
  }

  pub(crate) fn path(&self) -> &str {
    &self.path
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

/// A parameterised model of `crates/actor/bundle/specs` run on its own: a copy of
/// `<model>.qnt`, with `from` replaced by `to` when a mutation is given, next
/// to a module `main` that imports it with `params`. Both live in a temporary
/// directory that is removed on drop. quint resolves an import relative to the
/// importing file, so the model is copied next to the module.
pub(crate) struct ModelEntry {
  _dir: TempDir,
  spec: String,
}

fn resolve_model_spec_path(model: &str) -> PathBuf {
  if model.ends_with(".qnt") || model.contains('/') {
    return PathBuf::from(model);
  }
  let candidates = [
    format!("../../crates/actor/kernel/specs/impl/{model}_impl.qnt"),
    format!("../../crates/actor/kernel/specs/impl/{model}.qnt"),
    format!("../../crates/actor/kernel/specs/boundary/{model}_boundary.qnt"),
    format!("../../crates/actor/kernel/specs/boundary/{model}.qnt"),
    format!("../../crates/actor/kernel/specs/interface/{model}_contract.qnt"),
    format!("../../crates/actor/kernel/specs/interface/{model}.qnt"),
    format!("../../crates/actor/kernel/specs/{model}.qnt"),
    format!("../../crates/actor/bundle/specs/impl/{model}_impl.qnt"),
    format!("../../crates/actor/bundle/specs/impl/{model}.qnt"),
    format!("../../crates/actor/bundle/specs/boundary/{model}_boundary.qnt"),
    format!("../../crates/actor/bundle/specs/boundary/{model}.qnt"),
    format!("../../crates/actor/bundle/specs/interface/{model}_contract.qnt"),
    format!("../../crates/actor/bundle/specs/interface/{model}.qnt"),
    format!("../../crates/actor/bundle/specs/{model}.qnt"),
  ];
  candidates
    .into_iter()
    .map(PathBuf::from)
    .find(|path| path.is_file())
    .unwrap_or_else(|| PathBuf::from(format!("../../crates/actor/bundle/specs/{model}.qnt")))
}

impl ModelEntry {
  pub(crate) fn new(model: &str, main: &str, params: &str, mutation: Option<(&str, &str)>) -> Self {
    let spec_path = resolve_model_spec_path(model);
    let stem = spec_path.file_stem().and_then(|s| s.to_str()).unwrap_or(model);
    let model_name = stem
      .strip_suffix("_impl")
      .or_else(|| stem.strip_suffix("_boundary"))
      .or_else(|| stem.strip_suffix("_contract"))
      .unwrap_or(stem);
    let source =
      fs::read_to_string(&spec_path).unwrap_or_else(|err| panic!("read the model {}: {err}", spec_path.display()));
    let text = match mutation {
      | Some((from, to)) => {
        assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {model}.qnt");
        source.replace(from, to)
      },
      | None => source,
    };
    let dir = TempDir::new(&format!("fraktor-actor-mbt-{stem}"));
    let model_dir = dir.path().join("model");
    fs::create_dir(&model_dir).expect("create the model directory");
    fs::write(model_dir.join(format!("{stem}.qnt")), text).expect("copy the model");
    let entry = dir.path().join(format!("{stem}.qnt"));
    fs::write(
      &entry,
      format!("module {main} {{\n  import {model_name}_model({params}).* from \"./model/{stem}\"\n}}\n"),
    )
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
  mode: ReplayMode,
  test_name: &'a str,
  spec: &'a str,
  main: Option<&'a str>,
  bounds: (&'a str, usize, usize),
}

pub(crate) fn assert_rejects_mutants<D>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  (seed, max_samples, max_steps): (&str, usize, usize),
  mutants: &[TraceMutant<'_, <D as Driver>::State>],
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let unfixed: Vec<_> = mutants.iter().map(|mutant| (mutant, None)).collect();
  let target = MutantTarget {
    mode: ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"),
    test_name,
    spec,
    main,
    bounds: (seed, max_samples, max_steps),
  };
  reject_each_mutant(&target, &unfixed, default_trace_start, driver);
}

/// [`assert_rejects_mutants`] on the traces of the ITF cache, whatever
/// `FRAKTOR_MBT_MODE` names, for a test that needs no quint CLI.
pub(crate) fn assert_rejects_cached_mutants<D>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  bounds: (&str, usize, usize),
  mutants: &[TraceMutant<'_, <D as Driver>::State>],
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let unfixed: Vec<_> = mutants.iter().map(|mutant| (mutant, None)).collect();
  let target = MutantTarget { mode: ReplayMode::Cache, test_name, spec, main, bounds };
  reject_each_mutant(&target, &unfixed, default_trace_start, driver);
}

/// [`assert_rejects_mutants`] with an explicit trace-start predicate for specs
/// whose initial step is not named `"init"` or `"Init"`.
pub(crate) fn assert_rejects_mutants_with_start<D>(
  test_name: &str,
  spec: &str,
  bounds: (&str, usize, usize),
  mutants: &[TraceMutant<'_, <D as Driver>::State>],
  is_trace_start: fn(&dyn StepView) -> bool,
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  assert_rejects_mutants_with_main_and_start(test_name, spec, None, bounds, mutants, is_trace_start, driver);
}

/// [`assert_rejects_mutants_with_start`] with an explicit main module name.
pub(crate) fn assert_rejects_mutants_with_main_and_start<D>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  bounds: (&str, usize, usize),
  mutants: &[TraceMutant<'_, <D as Driver>::State>],
  is_trace_start: fn(&dyn StepView) -> bool,
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let unfixed: Vec<_> = mutants.iter().map(|mutant| (mutant, None)).collect();
  let target =
    MutantTarget { mode: ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"), test_name, spec, main, bounds };
  reject_each_mutant(&target, &unfixed, is_trace_start, driver);
}

/// [`assert_rejects_mutants`] for a spec whose traces each mutant breaks at a
/// known action: each mutant names, beside the difference, the action after
/// which the replay first differs from the model.
pub(crate) fn assert_rejects_mutants_at<D>(
  test_name: &str,
  spec: &str,
  main: Option<&str>,
  bounds: (&str, usize, usize),
  mutants: &[(TraceMutant<'_, <D as Driver>::State>, &str)],
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let fixed: Vec<_> = mutants.iter().map(|(mutant, at)| (mutant, Some(*at))).collect();
  let target =
    MutantTarget { mode: ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"), test_name, spec, main, bounds };
  reject_each_mutant(&target, &fixed, default_trace_start, driver);
}

/// [`assert_rejects_mutants_at`] with an explicit trace-start predicate.
pub(crate) fn assert_rejects_mutants_at_with_start<D>(
  test_name: &str,
  spec: &str,
  bounds: (&str, usize, usize),
  mutants: &[(TraceMutant<'_, <D as Driver>::State>, &str)],
  is_trace_start: fn(&dyn StepView) -> bool,
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let fixed: Vec<_> = mutants.iter().map(|(mutant, at)| (mutant, Some(*at))).collect();
  let target =
    MutantTarget { mode: ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"), test_name, spec, main: None, bounds };
  reject_each_mutant(&target, &fixed, is_trace_start, driver);
}

fn reject_each_mutant<D>(
  target: &MutantTarget<'_>,
  mutants: &[(&TraceMutant<'_, <D as Driver>::State>, Option<&str>)],
  is_trace_start: fn(&dyn StepView) -> bool,
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let (seed, max_samples, max_steps) = target.bounds;
  let source = fs::read_to_string(target.spec).expect("read the spec");
  let spec_dir = Path::new(target.spec).parent().expect("a spec directory");
  let file = Path::new(target.spec).file_name().expect("a spec file").to_owned();
  let cache_mode = target.mode == ReplayMode::Cache;
  assert_all_rejected(mutants.iter().map(|&(&TraceMutant { name, from, to, differs }, at)| {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in {}", target.spec);
    let dir = TempDir::new(&format!("fraktor-actor-mutant-{name}"));
    let spec_subdir = dir.path().join("spec");
    fs::create_dir(&spec_subdir).expect("create mutant spec directory");
    let path = spec_subdir.join(&file);
    let mutated = rewrite_relative_imports(
      &source.replacen(from, to, 1).replace("invariant contractKept =", "val contractKept ="),
      spec_dir,
      &spec_subdir,
    );
    fs::write(&path, mutated).expect("write the mutant");
    let path = path.to_str().expect("a UTF-8 temporary path");
    let label = format!("{} {name}", target.test_name);
    let expected_traces = if cache_mode {
      let config = Config {
        test_name: label.clone(),
        gen_config: RunConfig {
          spec: path.to_string(),
          main: target.main.map(str::to_string),
          init: None,
          step: None,
          max_samples: Some(max_samples),
          max_steps: Some(max_steps),
          seed: seed.to_string(),
        },
      };
      Some(
        ItfRunner::verified_trace_count_for_config(env!("CARGO_MANIFEST_DIR"), &config)
          .unwrap_or_else(|err| panic!("{label}: failed to verify cached trace count: {err:#}")),
      )
    } else {
      Some(max_samples)
    };
    let expectation = RejectionExpectation { at, at_step: None, differs, is_trace_start, expected_traces };
    rejected_with_expectation(&label, driver(), expectation, |observed| {
      replay_mbt_in(target.mode, &label, path, target.main, target.bounds, observed)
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
pub(crate) fn default_trace_start(step: &dyn StepView) -> bool {
  matches!(step.action_taken(), "init" | "Init")
}

/// A negative control that a spec holds as a run of its own. The run takes a
/// broken action, and the implementation must differ from it at state number
/// `step` (from 0), after the action `at`, where
/// `differs(model, implementation)` holds.
pub(crate) struct BrokenRun<S> {
  pub(crate) run: &'static str,
  pub(crate) step: usize,
  pub(crate) at: &'static str,
  pub(crate) differs: fn(&S, &S) -> bool,
}

/// Asserts that the implementation rejects each broken run at the step, after
/// the action, and on the difference that the control names. `replay` replays
/// the named run of the spec with the driver that it is given.
pub(crate) fn assert_rejects_broken_runs<D: Driver>(
  controls: &[BrokenRun<D::State>],
  driver: impl Fn() -> D,
  replay: impl Fn(&str, ObservedDriver<D>) -> Result,
) {
  assert_all_rejected(controls.iter().map(|&BrokenRun { run, step, at, differs }| {
    let expectation = RejectionExpectation {
      at: Some(at),
      at_step: Some(step),
      differs,
      is_trace_start: default_trace_start,
      expected_traces: Some(1),
    };
    rejected_with_expectation(run, driver(), expectation, |observed| replay(run, observed))
  }));
}

/// The first state at which a trace differs from its model.
struct Divergence {
  action: String,
  /// The number of the state in its trace, from 0.
  step: usize,
  model: String,
  implementation: String,
  expected: bool,
}

struct RejectionExpectation<'a, S> {
  at: Option<&'a str>,
  at_step: Option<usize>,
  differs: fn(&S, &S) -> bool,
  is_trace_start: fn(&dyn StepView) -> bool,
  expected_traces: Option<usize>,
}

struct Observation<S> {
  action: String,
  step: usize,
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
      step: 0,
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
      self.step = 0;
    } else {
      self.step += 1;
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
        step: self.step,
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
    (at, at_step): (Option<&str>, Option<usize>),
    expected_traces: Option<usize>,
    replay_result: Result,
  ) -> result::Result<(), String> {
    let mut expected_at = at.map_or_else(String::new, |action| format!(" after {action}"));
    if let Some(step) = at_step {
      expected_at.push_str(&format!(" at step {step}"));
    }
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
        !(at.is_none_or(|action| divergence.action == action)
          && at_step.is_none_or(|step| divergence.step == step)
          && divergence.expected)
      })
      .map(|divergence| {
        format!(
          "after {} at step {}\nmodel: {}\nimplementation: {}",
          divergence.action, divergence.step, divergence.model, divergence.implementation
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
  let expectation =
    RejectionExpectation { at, at_step: None, differs, is_trace_start: default_trace_start, expected_traces: None };
  rejected_with_expectation(name, driver, expectation, replay)
}

/// [`rejected_as_named`] with an explicit trace-start predicate for specs
/// whose initial step is not named `"init"` or `"Init"`. When
/// `expected_traces` is `Some(count)`, the replay must observe at least
/// `count` trace starts.
pub(crate) fn rejected_as_named_with_start<D: Driver>(
  name: &str,
  driver: D,
  at: Option<&str>,
  differs: fn(&D::State, &D::State) -> bool,
  is_trace_start: fn(&dyn StepView) -> bool,
  expected_traces: Option<usize>,
  replay: impl FnOnce(ObservedDriver<D>) -> Result,
) -> result::Result<(), String> {
  let expectation = RejectionExpectation { at, at_step: None, differs, is_trace_start, expected_traces };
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
  let verdict =
    observation.borrow().verdict(name, (expectation.at, expectation.at_step), expectation.expected_traces, result);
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
pub(crate) fn assert_rejects_run_mutants<D>(
  spec: &str,
  seed: &str,
  mutants: &[RunMutant<'_, <D as Driver>::State>],
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let source = fs::read_to_string(spec).expect("read the spec");
  let spec_dir = Path::new(spec).parent().expect("a spec directory");
  let file = Path::new(spec).file_name().expect("a spec file").to_owned();
  let cache_mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache;
  assert_all_rejected(mutants.iter().map(|&RunMutant { name, from, to, run, at, differs }| {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in {spec}");
    let dir = TempDir::new(&format!("fraktor-actor-run-mutant-{name}"));
    let path = dir.path().join(&file);
    let rewritten = rewrite_relative_imports(&without_expects(&source.replacen(from, to, 1)), spec_dir, dir.path());
    fs::write(&path, rewritten).expect("write the mutant");
    let mut config = named_mbt_config(path.to_str().expect("a UTF-8 temporary path"), run, seed);
    config.test_name = format!("{run} {name}");
    rejected_as_named(&format!("{run} {name}"), driver(), Some(at), differs, |observed| {
      if cache_mode {
        ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, observed)
      } else {
        run_test(observed, config)
      }
    })
  }));
}

/// Runs `driver` against the traces of `spec` that take `step` instead of the
/// spec's own `step` action, for a spec that keeps a narrower step for the
/// model-based test of one behavior.
pub(crate) fn run_mbt_with_step<D>(
  test_name: &str,
  spec: &str,
  step: &str,
  default_seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: test_name.to_string(),
    gen_config: RunConfig {
      spec: spec.to_string(),
      main: resolve_main(spec, None),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(default_seed),
    },
  };
  let outcome = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver)
  } else {
    run_test(driver, config)
  };
  if let Err(err) = outcome {
    panic!("{err:#}");
  }
}

pub(crate) fn pick_i64(step: &dyn StepView, name: &str) -> Result<i64> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(i64::deserialize(pick.clone())?)
}

pub(crate) fn pick_bool(step: &dyn StepView, name: &str) -> Result<bool> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(bool::deserialize(pick.clone())?)
}

pub(crate) fn pick_enum<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  pick_value(step, name)
}

pub(crate) fn pick_value<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

#[cfg(test)]
mod rejection_test;
