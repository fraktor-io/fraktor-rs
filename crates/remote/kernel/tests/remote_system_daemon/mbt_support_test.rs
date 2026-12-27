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
use quint_connect::Result as ReplayResult;

/// The arguments of `quint run`. The entry of the ITF cache has the same ones.
pub(crate) struct Walks<'a> {
  pub(crate) entry: &'a str,
  pub(crate) step: &'a str,
  pub(crate) seed: &'a str,
  pub(crate) max_samples: usize,
  pub(crate) max_steps: usize,
}

struct TraceDir(PathBuf);

impl Drop for TraceDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// Replays `walks` of `spec` in the mode that `FRAKTOR_MBT_MODE` names.
pub(crate) fn run_mbt<D: ReplayDriver>(spec: &str, walks: &Walks<'_>, driver: impl Fn() -> D) -> ReplayResult<()> {
  match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), walks.entry, driver()),
    | ReplayMode::Live => walks.generate(spec).iter().try_for_each(|trace| ItfRunner::replay_bytes(trace, driver())),
  }
}

impl Walks<'_> {
  /// Runs Quint, and returns every walk as a trace of its own.
  fn generate(&self, spec: &str) -> Vec<Vec<u8>> {
    let dir = env::temp_dir().join(format!("fraktor-remote-daemon-{}-{}", process::id(), self.step));
    fs::create_dir(&dir).unwrap_or_else(|error| panic!("create {}: {error}", dir.display()));
    let dir = TraceDir(dir);
    let samples = self.max_samples.to_string();
    let output = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
      .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")))
      .args(["run", spec, "--mbt", "--verbosity=0", "--init=init"])
      .arg(format!("--step={}", self.step))
      .arg(format!("--seed={}", self.seed))
      .arg(format!("--max-samples={samples}"))
      .arg(format!("--n-traces={samples}"))
      .arg(format!("--max-steps={}", self.max_steps))
      .arg(format!("--out-itf={}", dir.0.join("walk_{seq}.itf.json").display()))
      .output()
      .expect("run quint");
    assert!(output.status.success(), "{}: {}", output.status, String::from_utf8_lossy(&output.stderr));
    let mut files: Vec<PathBuf> =
      fs::read_dir(&dir.0).expect("the traces").map(|entry| entry.expect("a trace").path()).collect();
    files.sort();
    assert_eq!(files.len(), self.max_samples, "Quint writes every walk");
    files.iter().map(|file| fs::read(file).expect("a trace")).collect()
  }
}
