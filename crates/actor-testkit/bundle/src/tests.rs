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

//! Helpers shared by the tests of the crate.

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{Config, RunConfig},
  Driver, Result,
};
use serde::de::DeserializeOwned;

mod mbt_support_test;

/// Reads the nondeterministic pick `name` of `step`.
use std::path::Path;
use std::{fs, io, process::Command};

pub(crate) use mbt_support_test::{
  assert_rejected_as_named, assert_rejected_as_named_with_start, assert_rejected_at, replay_mbt, run_mbt, Mutant,
  Traces,
};

/// Reads the nondeterministic pick `name` of `step`.
pub(crate) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

/// The source change and the first mismatch expected from replaying its traces.
pub(crate) struct MbtMutant<S> {
  pub(crate) name: &'static str,
  pub(crate) from: &'static str,
  pub(crate) to: &'static str,
  pub(crate) at: &'static str,
  pub(crate) differs: fn(&S, &S) -> bool,
}

/// Checks that each mutant differs from the implementation as specified.
pub(crate) fn assert_rejects_mutants<D>(
  spec: &str,
  seed: &str,
  samples: usize,
  steps: usize,
  mutants: &[MbtMutant<<D as Driver>::State>],
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State> + Default,
{
  assert_rejects_mutants_with_start::<D>(spec, (seed, samples, steps), mutants, mbt_support_test::default_trace_start);
}

/// [`assert_rejects_mutants`] on the walks of the ITF cache, which needs no Quint.
pub(crate) fn assert_rejects_cached_mutants<D>(
  spec: &str,
  seed: &str,
  samples: usize,
  steps: usize,
  mutants: &[MbtMutant<<D as Driver>::State>],
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State> + Default,
{
  let start = mbt_support_test::default_trace_start;
  assert_rejects_mutants_in::<D>(ReplayMode::Cache, spec, (seed, samples, steps), mutants, start);
}

/// [`assert_rejects_mutants`] with an explicit trace-start predicate.
pub(crate) fn assert_rejects_mutants_with_start<D>(
  spec: &str,
  (seed, samples, steps): (&str, usize, usize),
  mutants: &[MbtMutant<<D as Driver>::State>],
  is_trace_start: fn(&dyn StepView) -> bool,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State> + Default,
{
  let mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE");
  assert_rejects_mutants_in::<D>(mode, spec, (seed, samples, steps), mutants, is_trace_start);
}

fn assert_rejects_mutants_in<D>(
  mode: ReplayMode,
  spec: &str,
  (seed, samples, steps): (&str, usize, usize),
  mutants: &[MbtMutant<<D as Driver>::State>],
  is_trace_start: fn(&dyn StepView) -> bool,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State> + Default,
{
  let cache_mode = mode == ReplayMode::Cache;
  for &MbtMutant { name, from, to, at, differs } in mutants {
    let mutant = mbt_support_test::Mutant::new(name, spec, from, to);
    let config = Config {
      test_name: String::from(name),
      gen_config: RunConfig {
        spec: String::from(mutant.spec()),
        main: None,
        init: None,
        step: None,
        max_samples: Some(samples),
        max_steps: Some(steps),
        seed: String::from(seed),
      },
    };
    let expected_traces = if cache_mode {
      Some(
        ItfRunner::verified_trace_count_for_config(env!("CARGO_MANIFEST_DIR"), &config)
          .unwrap_or_else(|err| panic!("{name}: failed to verify cached trace count: {err:#}")),
      )
    } else {
      Some(samples)
    };
    let expectation = mbt_support_test::RejectionExpectation { at: &[at], differs, is_trace_start, expected_traces };
    mbt_support_test::assert_rejected_with_expectation(name, D::default(), expectation, |driver| {
      if cache_mode {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
      } else {
        mbt_support_test::run_mbt(name, mutant.spec(), seed, samples, steps, driver)
      }
    });
  }
}

/// A source change that the run `run` shows, and the mismatch expected from
/// playing it.
pub(crate) struct RunMutant<S> {
  pub(crate) name: &'static str,
  pub(crate) from: &'static str,
  pub(crate) to: &'static str,
  pub(crate) run: &'static str,
  pub(crate) at: &'static str,
  pub(crate) differs: fn(&S, &S) -> bool,
}

/// Checks that each mutant differs from the implementation as specified, in
/// its run of the module `main`.
pub(crate) fn assert_rejects_run_mutants<D>(
  spec: &str,
  main: &str,
  mutants: &[RunMutant<<D as Driver>::State>],
  driver: impl Fn() -> D,
) where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  for &RunMutant { name, from, to, run, at, differs } in mutants {
    let expectation = mbt_support_test::RejectionExpectation {
      at: &[at],
      differs,
      is_trace_start: mbt_support_test::default_trace_start,
      expected_traces: None,
    };
    mbt_support_test::assert_rejected_with_expectation(&format!("{name} {run}"), driver(), expectation, |observed| {
      replay_mbt(spec, Some((name, &[(from, to)])), Traces::Run { main, run }, observed)
    });
  }
}

/// Asserts that Quint finds `mutant` breaking the spec's `invariant` at the
/// action the mutant changes.
pub(crate) fn assert_invariant_rejects<S>(spec: &str, seed: &str, steps: usize, mutant: &MbtMutant<S>) {
  let model = Mutant::new(mutant.name, spec, mutant.from, mutant.to);
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let stem = Path::new(spec).file_stem().and_then(|s| s.to_str()).expect("UTF-8 spec stem");
    let entry_id = format!("{stem}/invariant_mutant/{}", mutant.name);
    ItfRunner::verify_counterexample_action(env!("CARGO_MANIFEST_DIR"), &entry_id, mutant.at).unwrap_or_else(|err| {
      panic!("{} must violate the invariant at `{}` in cache mode: {err:#}", mutant.name, mutant.at)
    });
    return;
  }
  let trace = Path::new(model.spec()).with_extension("itf.json");
  // Quint exits right after printing, and Node then drops what a full pipe has not taken yet. A
  // regular file takes every write at once.
  let printed = trace.with_extension("out");
  let stdout = fs::File::create(&printed).expect("create the file for Quint's output");
  let stderr = stdout.try_clone().expect("share the file for Quint's output");
  let mut cmd = Command::new("quint");
  cmd.args(["run", model.spec(), "--invariant=invariant", "--mbt", "--seed", seed, "--max-samples=200"]);
  if let Some(stem) = Path::new(spec).file_stem().and_then(|s| s.to_str()) {
    if let Some(stripped) =
      stem.strip_suffix("_contract").or_else(|| stem.strip_suffix("_boundary")).or_else(|| stem.strip_suffix("_impl"))
    {
      if let Ok(source) = fs::read_to_string(model.spec()) {
        let modules: Vec<&str> = source
          .lines()
          .filter_map(|line| {
            let rest = line.trim_start().strip_prefix("module ")?;
            rest.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').next().filter(|name| !name.is_empty())
          })
          .collect();
        if modules.len() > 1 && !modules.contains(&stem) && modules.contains(&stripped) {
          cmd.arg(format!("--main={stripped}"));
        }
      }
    }
  }
  let status = cmd
    .arg(format!("--max-steps={steps}"))
    .arg("--out-itf")
    .arg(&trace)
    .env("NO_COLOR", "1")
    .env_remove("FORCE_COLOR")
    .stdout(stdout)
    .stderr(stderr)
    .status()
    .expect("run Quint against the mutant");
  let text = fs::read(&printed).expect("read Quint's output");
  let text = String::from_utf8_lossy(&text);
  assert!(
    status.code() == Some(1) && text.contains("[violation]"),
    "{} must violate the invariant, but quint ended with {status}, stdout and stderr:\n{text}",
    mutant.name
  );
  let trace: serde_json::Value =
    serde_json::from_slice(&fs::read(trace).expect("read the counterexample")).expect("decode the counterexample");
  let action =
    trace["states"].as_array().and_then(|states| states.last()).and_then(|state| state["mbt::actionTaken"].as_str());
  assert_eq!(action, Some(mutant.at), "{} must violate the invariant at the mutated action", mutant.name);
}
