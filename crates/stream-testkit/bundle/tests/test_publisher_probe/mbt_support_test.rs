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

//! Replays the walks of a spec from the ITF cache, or from the Quint CLI through
//! `ItfRunner::replay_bytes`.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{self, Command},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode};
use quint_connect::Result;

/// The arguments of `quint run`. The entry of the ITF cache has the same ones.
pub(crate) struct QuintRun<'a> {
  pub(crate) entry: &'a str,
  pub(crate) step: &'a str,
  pub(crate) seed: &'a str,
  pub(crate) max_samples: usize,
  pub(crate) max_steps: usize,
}

/// A directory for the traces of one run.
struct TraceDir(PathBuf);

impl Drop for TraceDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// Replays the walks of `run` in the mode that `FRAKTOR_MBT_MODE` names.
pub(crate) fn run_mbt<D: ReplayDriver>(spec: &str, run: &QuintRun<'_>, driver: impl Fn() -> D) -> Result {
  match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), run.entry, driver()),
    | ReplayMode::Live => run.generate(spec).iter().try_for_each(|trace| ItfRunner::replay_bytes(trace, driver())),
  }
}

impl QuintRun<'_> {
  /// Runs Quint, and returns every walk as a trace of its own.
  fn generate(&self, spec: &str) -> Vec<Vec<u8>> {
    // The specs of one test binary share the names of their steps, but not of their entries.
    let dir =
      env::temp_dir().join(format!("fraktor-stream-testkit-{}-{}", process::id(), self.entry.replace('/', "-")));
    fs::create_dir(&dir).unwrap_or_else(|error| panic!("create {}: {error}", dir.display()));
    let dir = TraceDir(dir);
    let output = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .args(["run", spec, "--mbt", "--verbosity=0", "--init=init"])
      .arg(format!("--step={}", self.step))
      .arg(format!("--seed={}", self.seed))
      .arg(format!("--max-samples={}", self.max_samples))
      .arg(format!("--n-traces={}", self.max_samples))
      .arg(format!("--max-steps={}", self.max_steps))
      .arg(format!("--out-itf={}", dir.0.join("walk_{seq}.itf.json").display()))
      .output()
      .expect("run quint");
    assert!(output.status.success(), "{}: {}", output.status, String::from_utf8_lossy(&output.stderr));
    let files = fs::read_dir(&dir.0).expect("the traces").map(|entry| entry.expect("a trace").path());
    let traces: Vec<_> = files.map(|file| fs::read(file).expect("a trace")).collect();
    assert_eq!(traces.len(), self.max_samples, "Quint writes every walk");
    traces
  }
}
