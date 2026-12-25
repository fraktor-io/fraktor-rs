// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the named runs of
//! `crates/actor/adaptor-std/specs/boundary/std_shutdown_hooks_boundary.qnt` from
//! `std_shutdown_hooks_traces.json` through the real Unix `SIGTERM` path (#143).
//!
//! Each run executes in a child test process, because the process-wide
//! registry shuts down only once. `triggerShutdown` raises a real `SIGTERM`
//! that passes through the self-pipe handler, the watcher thread, and the
//! registry before it reaches the child's counting handler. That handler runs
//! only after every hook finished, so `completeHooks` has nothing left to do
//! here; the `Running` phase and the waiting and reentrant triggers are
//! replayed against the registry in `shutdown_hook_registry_mbt_test.rs`.

use alloc::{format, string::String, vec::Vec};
use core::sync::atomic::Ordering;
use std::{
  collections::BTreeMap,
  env,
  io::{self, Write},
};

use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
use serde::Deserialize;

use super::{counting_hook, install_counting_sigterm_handler, raise_sigterm_and_wait, run_child_test, EXECUTED};
use crate::shutdown_hooks::StdShutdownHooks;

const RUN_ENV: &str = "FRAKTOR_UNIX_SIGNAL_MBT_RUN";
const DIVERGED: &str = "MBT-DIVERGED";
const REPLAYED: &str = "MBT-REPLAYED";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  in_progress: bool,
  registered_count: usize,
  executed_count: usize,
  last_rejected: bool,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Observed,
}

#[derive(Default)]
struct Replay {
  slots: BTreeMap<usize, ShutdownHookId>,
  in_progress: bool,
  last_rejected: bool,
}

impl Replay {
  fn add_hook(&mut self, slot: usize) {
    match StdShutdownHooks.add_hook(&format!("mbt-signal-hook-{slot}"), counting_hook()) {
      | Ok(id) => {
        self.slots.insert(slot, id);
        self.last_rejected = false;
      },
      | Err(ShutdownHookError::ShutdownInProgress) => self.last_rejected = true,
    }
  }

  fn remove_hook(&mut self, slot: usize) {
    let id = self.slots.get(&slot).copied().unwrap_or(ShutdownHookId::new(999));
    match StdShutdownHooks.remove_hook(id) {
      | Ok(_) => {
        self.slots.remove(&slot);
        self.last_rejected = false;
      },
      | Err(ShutdownHookError::ShutdownInProgress) => self.last_rejected = true,
    }
  }

  fn trigger_shutdown(&mut self) {
    raise_sigterm_and_wait();
    self.in_progress = true;
    self.slots.clear();
    self.last_rejected = false;
  }

  fn step(&mut self, action: &str) {
    match action {
      | "addHook(1)" => self.add_hook(1),
      | "addHook(2)" => self.add_hook(2),
      | "removeHook(1)" => self.remove_hook(1),
      | "removeHook(2)" => self.remove_hook(2),
      | "triggerShutdown" => self.trigger_shutdown(),
      | "completeHooks" => {},
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_shutdown_hooks trace: {other}"),
    }
  }

  fn observed(&self) -> Observed {
    Observed {
      in_progress: self.in_progress,
      registered_count: self.slots.len(),
      executed_count: EXECUTED.load(Ordering::Acquire),
      last_rejected: self.last_rejected,
    }
  }
}

fn divergence_line(step: usize, action: &str, model: &Observed, real: &Observed) -> String {
  format!("{DIVERGED} step={step} action={action} model={model:?} real={real:?}")
}

#[test]
fn unix_signal_mbt_child_helper() {
  let Ok(run) = env::var(RUN_ENV) else {
    return;
  };
  install_counting_sigterm_handler();
  let rows = trace_rows(&run);
  let mut replay = Replay::default();
  for (step, row) in rows.iter().enumerate() {
    replay.step(&row.action);
    let real = replay.observed();
    if real != row.s {
      report_to_parent(&divergence_line(step, &row.action, &row.s, &real));
      return;
    }
  }
  report_to_parent(&format!("{REPLAYED} {}", rows.len()));
}

fn report_to_parent(line: &str) {
  writeln!(io::stdout().lock(), "{line}").expect("report replay result to the parent");
}

fn trace_rows(run: &str) -> Vec<Row> {
  let mut traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("../../tests/std_shutdown_hooks_traces.json"))
      .expect("std_shutdown_hooks fixture decodes");
  traces.remove(run).unwrap_or_else(|| panic!("missing trace {run}"))
}

/// Replays `run` in a child process and returns its divergence line, if any,
/// after checking that a child without divergence replayed every fixture row.
fn replay_in_child(run: &str) -> Option<String> {
  let rows = trace_rows(run);
  let output = run_child_test(
    "shutdown_hooks::unix_signal_handler::tests::unix_signal_handler_mbt_test::unix_signal_mbt_child_helper",
    RUN_ENV,
    run,
  );
  let stdout = String::from_utf8_lossy(&output.stdout);
  let diverged = stdout.lines().find(|line| line.starts_with(DIVERGED)).map(String::from);
  if diverged.is_none() {
    let replayed = format!("{REPLAYED} {}", rows.len());
    assert!(stdout.lines().any(|line| line == replayed), "replay child for {run} did not replay every row:\n{stdout}");
  }
  diverged
}

const fn observed(in_progress: bool, registered_count: usize, executed_count: usize, last_rejected: bool) -> Observed {
  Observed { in_progress, registered_count, executed_count, last_rejected }
}

#[test]
fn std_shutdown_hooks_signal_replays_positive_runs() {
  for run in ["addRemoveAndTriggerTest", "lateAddAndRemoveRejectedTest"] {
    assert_eq!(replay_in_child(run), None, "{run} must replay through SIGTERM without diverging");
  }
}

#[test]
fn std_shutdown_hooks_signal_rejects_negative_control_runs() {
  for (run, step, action, model, real) in [
    ("allowLateAddViolatesInvariantTest", 3, "addHook(2)", observed(true, 1, 1, false), observed(true, 0, 1, true)),
    ("runCancelledHookDivergesTest", 4, "triggerShutdown", observed(true, 0, 2, false), observed(true, 0, 1, false)),
    (
      "runTwiceOnSecondTriggerDivergesTest",
      5,
      "triggerShutdown",
      observed(true, 0, 4, false),
      observed(true, 0, 2, false),
    ),
  ] {
    assert_eq!(
      replay_in_child(run),
      Some(divergence_line(step, action, &model, &real)),
      "broken run {run} must diverge from the real SIGTERM path"
    );
  }
}
