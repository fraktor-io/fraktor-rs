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

//! Replays the walks of a spec of the global offsets, from the ITF cache or from the Quint CLI.

use std::{
  cell::RefCell,
  collections::BTreeSet,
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

const SEED: &str = "0x952";
const SAMPLES: usize = 20;
const STEPS: usize = 20;

#[derive(Debug, Default)]
struct Log {
  action: String,
  actions: BTreeSet<String>,
  divergence: Option<String>,
}

/// A state of the model, or one of the storage with the log of its replay.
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
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.log.is_none() { (self, other) } else { (other, self) };
    let fields = |side: &Self| serde_json::to_value(&side.state).expect("a state");
    let (model, real) = (fields(model), (fields(real), real.log.as_ref().expect("one side is the storage")));
    let difference = first_difference(&model, &real.0);
    if let Some(difference) = &difference {
      let mut log = real.1.borrow_mut();
      log.divergence = Some(format!("{} {difference}", log.action));
    }
    difference.is_none()
  }
}

fn first_difference(model: &Value, real: &Value) -> Option<String> {
  let fields = model.as_object().expect("a state with named fields").iter();
  let mut different = fields.filter(|(field, want)| real[field.as_str()] != **want);
  different.next().map(|(field, want)| format!("{field}: model {want}, storage {}", real[field.as_str()]))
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
    ReplayConfig { state: &["state"], ..D::config() }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken().to_owned();
    self.driver.step(step)?;
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.clone());
    log.action = action;
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared { state: self.driver.observe_state()?, log: Some(Rc::clone(&self.log)) })
  }
}

/// The argument `name` that the walk recorded for the action of `step`.
pub(crate) fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} picks {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{name}: {error}"))
}

/// Replays walks of `spec` that take `step`. Returns the replayed actions, or the first divergence.
pub(crate) fn run_mbt<D: ReplayDriver>(
  spec: &str,
  step: &str,
  driver: impl Fn() -> D,
) -> Result<BTreeSet<String>, String>
where
  D::State: Serialize + DeserializeOwned,
{
  let module = Path::new(spec).file_stem().and_then(OsStr::to_str).expect("the name of a spec");
  let log = Rc::new(RefCell::new(Log::default()));
  let watched = || Watched { driver: driver(), log: Rc::clone(&log) };
  let verdict = match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{module}/{step}"), watched())
    },
    | ReplayMode::Live => {
      generate(spec, module, step).iter().try_for_each(|trace| ItfRunner::replay_bytes(trace, watched()))
    },
  };
  let mut log = log.borrow_mut();
  match (verdict, log.divergence.take()) {
    | (Ok(()), None) => Ok(log.actions.clone()),
    | (Err(_), Some(divergence)) => Err(divergence),
    | (verdict, _) => panic!("{step}: the replay stopped without a divergence: {verdict:?}"),
  }
}

struct TraceDir(PathBuf);

impl Drop for TraceDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// Runs Quint in the directory of the crate, since other tests change the one of the process.
fn generate(spec: &str, module: &str, step: &str) -> Vec<Vec<u8>> {
  let dir = TraceDir(env::temp_dir().join(format!("fraktor-offset-mbt-{}-{module}-{step}", process::id())));
  fs::create_dir(&dir.0).unwrap_or_else(|error| panic!("create {}: {error}", dir.0.display()));
  let output = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
    .current_dir(env!("CARGO_MANIFEST_DIR"))
    .args(["run", spec, "--mbt", "--verbosity=0", "--init=init"])
    .arg(format!("--step={step}"))
    .arg(format!("--seed={SEED}"))
    .arg(format!("--max-samples={SAMPLES}"))
    .arg(format!("--n-traces={SAMPLES}"))
    .arg(format!("--max-steps={STEPS}"))
    .arg(format!("--out-itf={}", dir.0.join("{seq}.itf.json").display()))
    .output()
    .expect("run quint");
  assert!(output.status.success(), "{}: {}", output.status, String::from_utf8_lossy(&output.stderr));
  let trace = |walk| fs::read(dir.0.join(format!("{walk}.itf.json"))).expect("Quint writes every walk");
  (0..SAMPLES).map(trace).collect()
}
