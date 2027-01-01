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

//! Replays the traces of a spec, or of a copy of it that is broken, from the cache or from the Quint CLI.

use std::{
  env,
  ffi::OsStr,
  fs::{self, File},
  path::{Path, PathBuf},
  process::{self, Command},
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode};
use serde_json::Value;

/// A spec with one edit, which breaks an invariant.
pub(super) struct Mutant {
  pub(super) name: &'static str,
  pub(super) run: &'static str,
  pub(super) edit: (&'static str, &'static str),
  /// The invariant that the edit breaks, and the action that breaks it.
  pub(super) violates: (&'static str, &'static str),
}

/// What to replay.
pub(super) enum Trace<'a> {
  Run(&'a str),
  /// The run of a broken spec.
  Broken(&'a Mutant),
}

/// Replays `trace` of `spec` in the mode that `FRAKTOR_MBT_MODE` names. An error says where the two sides
/// differ first.
pub(super) fn run_mbt<D: ReplayDriver>(spec: &str, trace: &Trace<'_>, driver: D) -> Result<(), String> {
  let bytes = match (ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE"), trace) {
    | (ReplayMode::Cache, _) => return replay_cached(spec, trace, driver),
    | (ReplayMode::Live, Trace::Run(run)) => generate(spec, run),
    | (ReplayMode::Live, Trace::Broken(mutant)) => generate_broken(spec, mutant),
  };
  ItfRunner::replay_bytes(&bytes, driver).map_err(|error| error.root_cause().to_string())
}

/// Replays the registered trace in every mode, which needs no Quint.
pub(super) fn replay_cached<D: ReplayDriver>(spec: &str, trace: &Trace<'_>, driver: D) -> Result<(), String> {
  let module = Path::new(spec).file_stem().and_then(OsStr::to_str).expect("the name of a spec");
  let entry = match trace {
    | Trace::Run(run) => format!("{module}/{run}"),
    | Trace::Broken(mutant) => format!("{module}/mutant/{}", mutant.name),
  };
  ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    .map_err(|error| error.root_cause().to_string())
}

/// The trace that Quint writes for `run` of `spec`.
fn generate(spec: &str, run: &str) -> Vec<u8> {
  let dir = Scratch::new();
  let trace = dir.0.join("trace.itf.json");
  let printed = dir.quint(&["test", "--max-samples=1", &format!("--match=^{run}$")], Path::new(spec), &trace);
  fs::read(&trace).unwrap_or_else(|error| panic!("no trace of {run}: {error}\n{printed}"))
}

/// The trace of the run of `mutant`, after its edit has broken the invariant that it names.
fn generate_broken(spec: &str, mutant: &Mutant) -> Vec<u8> {
  let Mutant { name, run, edit: (before, after), violates: (invariant, action) } = mutant;
  let source = fs::read_to_string(spec).expect("read the spec");
  assert_eq!(source.matches(before).count(), 1, "{name}: `{before}` names one place");
  let edited = source.replacen(before, after, 1);
  let dir = Scratch::new();
  // The recorded evidence names a spec by its file.
  let copy = dir.0.join(Path::new(spec).file_name().expect("a spec file"));
  fs::write(&copy, &edited).expect("write the broken spec");
  let found = dir.0.join("violation.itf.json");
  let check = format!("--invariant={invariant}");
  let printed = dir.quint(&["run", "--mbt", "--max-samples=10000", "--max-steps=20", &check], &copy, &found);
  assert!(printed.contains("[violation]"), "{name}: {invariant} holds:\n{printed}");
  let found: Value = serde_json::from_slice(&fs::read(&found).expect("the violation")).expect("an ITF trace");
  let last = found["states"].as_array().and_then(|states| states.last()).expect("a state");
  assert_eq!(last["mbt::actionTaken"], **action, "{name}: the action that breaks {invariant}");
  fs::write(&copy, without_expect(&edited)).expect("write the broken spec");
  generate(copy.to_str().expect("a UTF-8 path"), run)
}

/// `source` without the `.expect(...)` of its runs. An edit breaks what the runs expect, and `quint test`
/// writes no trace for a run that fails.
fn without_expect(source: &str) -> String {
  let mut parts = source.split(".expect(");
  let mut kept = parts.next().expect("a part").to_owned();
  for part in parts {
    let mut open = 1_usize;
    let close = part.find(|c| {
      open = open + usize::from(c == '(') - usize::from(c == ')');
      open == 0
    });
    kept.push_str(&part[close.expect("a closed expectation") + 1..]);
  }
  kept
}

/// A directory of its own, which ends with the value.
struct Scratch(PathBuf);

impl Scratch {
  fn new() -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let next = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("fraktor-overrides-drop-{}-{next}", process::id()));
    // A killed run with the same process ID may have left one.
    drop(fs::remove_dir_all(&dir));
    fs::create_dir(&dir).expect("a new directory");
    Self(dir)
  }

  /// Runs Quint on `spec` with a fixed seed, lets it write to `trace`, and returns what it has printed.
  fn quint(&self, args: &[&str], spec: &Path, trace: &Path) -> String {
    // Quint exits right after it prints, and a full pipe would lose the rest. A file takes all of it.
    let path = self.0.join("quint.out");
    let stdout = File::create(&path).expect("a file for the output");
    let stderr = stdout.try_clone().expect("the same file");
    let status = Command::new(if cfg!(windows) { "quint.cmd" } else { "quint" })
      .args(args)
      .args(["--seed=0x739", "--verbosity=1"])
      .arg(format!("--out-itf={}", trace.display()))
      .arg(spec)
      .env_remove("FORCE_COLOR")
      .env("NO_COLOR", "1")
      .stdout(stdout)
      .stderr(stderr)
      .status()
      .expect("run quint");
    let printed = String::from_utf8_lossy(&fs::read(&path).expect("read the output")).into_owned();
    assert!(status.success() || printed.contains("[violation]"), "quint ended with {status}:\n{printed}");
    printed
  }
}

impl Drop for Scratch {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}
