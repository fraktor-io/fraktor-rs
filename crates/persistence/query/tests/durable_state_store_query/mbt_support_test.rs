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

//! Replays one test of a spec from the ITF cache, or from the Quint CLI through `ItfRunner::replay_bytes`.

use std::{
  env,
  ffi::OsStr,
  fs,
  path::{Path, PathBuf},
  process::{self, Command},
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode};
use quint_connect::Result as QuintResult;

/// Replays `test` of `spec` in the mode that `FRAKTOR_MBT_MODE` names.
pub(crate) fn run_mbt<D: ReplayDriver>(spec: &str, test: &str, driver: D) -> QuintResult {
  match ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let module = Path::new(spec).file_stem().and_then(OsStr::to_str).expect("the name of a spec");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("{module}/{test}"), driver)
    },
    | ReplayMode::Live => ItfRunner::replay_bytes(&generate(spec, test), driver),
  }
}

struct TraceDir(PathBuf);

impl Drop for TraceDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// Runs one test of the spec in Quint, and returns its trace.
fn generate(spec: &str, test: &str) -> Vec<u8> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let run = NEXT.fetch_add(1, Ordering::Relaxed);
  let dir = TraceDir(env::temp_dir().join(format!("fraktor-state-query-{}-{run}", process::id())));
  fs::create_dir(&dir.0).expect("a new directory");
  let trace = dir.0.join("trace.itf.json");
  let output = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
    .current_dir(env!("CARGO_MANIFEST_DIR"))
    .args(["test", spec, "--max-samples=1", "--seed=0x952", "--verbosity=0"])
    .arg(format!("--match=^{test}$"))
    .arg(format!("--out-itf={}", trace.display()))
    .output()
    .expect("run quint");
  assert!(output.status.success(), "{}: {}", output.status, String::from_utf8_lossy(&output.stderr));
  fs::read(trace).expect("the trace of the test")
}
