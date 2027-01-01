// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Reads the walks of the specs of this crate from `itf-cache/`, for the CI job that has no `quint`.
//!
//! The crates of the cluster family do not depend on `fraktor-testkit-itf`, so this is a small
//! reader of the same files, as `fraktor-config-kernel` has one. `xtask itf-cache verify` compares
//! the hashes of the files.

use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  thread,
};

use itf::{value::Record, Trace, Value};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Bundle {
  traces: Vec<Trace<Value>>,
}

/// One state of a cached walk and the action that led to it.
pub(crate) struct CachedStep {
  pub(crate) action: String,
  pub(crate) picks: Record,
  pub(crate) state: Value,
}

impl CachedStep {
  fn new(state: Value) -> Self {
    let Value::Record(mut variables) = state else { panic!("a state is a record") };
    let Some(Value::String(action)) = variables.remove("mbt::actionTaken") else { panic!("a state names its action") };
    let Some(Value::Record(picks)) = variables.remove("mbt::nondetPicks") else { panic!("a state has its picks") };
    let picks = picks.into_iter().filter_map(|(name, pick)| Some((name, chosen(pick)?))).collect();
    Self { action, picks, state: Value::Record(variables) }
  }
}

/// Returns the value of the option `pick`, which is `None` for a pick of another action.
fn chosen(pick: Value) -> Option<Value> {
  let Value::Record(mut option) = pick else { panic!("a pick is an option") };
  match option.get("tag") {
    | Some(Value::String(tag)) if tag == "Some" => option.remove("value"),
    | Some(Value::String(tag)) if tag == "None" => None,
    | tag => panic!("a pick is an option, not {tag:?}"),
  }
}

/// Returns whether `FRAKTOR_MBT_MODE` asks for the cached walks.
pub(crate) fn is_requested() -> bool {
  match env::var("FRAKTOR_MBT_MODE").as_deref() {
    | Ok("cache") => true,
    | Ok("live" | "") | Err(env::VarError::NotPresent) => false,
    | other => panic!("FRAKTOR_MBT_MODE is `live` or `cache`, not {other:?}"),
  }
}

/// Returns the steps of all cached walks of the action `step`, one walk after the other.
pub(crate) fn steps(module: &str, step: &str) -> Vec<CachedStep> {
  let name = if step == "step" { "init" } else { step };
  let path = repository().join(format!("itf-cache/traces/{module}/{name}.itf.json"));
  let text = fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
  let bundle: Bundle = serde_json::from_slice(&text).expect("a bundle of walks");
  let steps: Vec<_> =
    bundle.traces.into_iter().flat_map(|trace| trace.states).map(|state| CachedStep::new(state.value)).collect();
  assert!(!steps.is_empty(), "{} has no step", path.display());
  steps
}

/// Writes the line that `xtask mbt-trace-evidence` reads after `steps` steps were played. The path `spec`
/// starts at this crate.
pub(crate) fn record_evidence(spec: &str, steps: usize) {
  let Some(path) = env::var_os("FRAKTOR_MBT_TRACE_EVIDENCE").filter(|path| !path.is_empty()) else { return };
  let test = env::var("FRAKTOR_MBT_TEST_NAME")
    .ok()
    .filter(|name| !name.is_empty())
    .or_else(|| thread::current().name().map(str::to_owned));
  let spec = spec.strip_prefix("../../").map_or_else(
    || format!("crates/coordination/bundle/{spec}"),
    |of_another_crate| format!("crates/{of_another_crate}"),
  );
  let line = json!({ "spec": spec, "test": test, "steps": steps, "exit_code": 0, "mode": "quint-connect" });
  let mut file = OpenOptions::new().create(true).append(true).open(path).expect("the evidence file opens");
  file.write_all(format!("{line}\n").as_bytes()).expect("the evidence is written");
}

fn repository() -> PathBuf {
  env::var_os("FRAKTOR_ITF_CACHE_ROOT")
    .filter(|root| !root.is_empty())
    .map_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."), PathBuf::from)
}
