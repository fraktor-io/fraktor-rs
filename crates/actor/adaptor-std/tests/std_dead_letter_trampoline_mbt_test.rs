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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_dead_letter_trampoline_contract.qnt`
//! from `std_dead_letter_trampoline_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_dead_letter_trampoline`) on a
//! real [`SenderThreadTrampoline`] (#2176).
//!
//! The trampoline keeps its state per thread, so each run replays on a thread
//! of its own. Each job records its start and end as `10 * job + 1` and
//! `10 * job + 2`, and records its drop when it is dropped without running;
//! a job dropped that way may call `run` from its `Drop`. A panicking job is
//! caught around the outermost `run`.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real trampoline at the step that shows the mistake.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

use fraktor_actor_adaptor_std::SenderThreadTrampoline;
use fraktor_actor_port::{DeadLetterJob, DeadLetterTrampoline};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  events: Vec<u32>,
  dropped: Vec<u32>,
  panics: u32,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  detail: String,
}

#[derive(Default)]
struct Log {
  events: Vec<u32>,
  dropped: BTreeSet<u32>,
}

type SharedLog = Arc<Mutex<Log>>;

fn lock(log: &SharedLog) -> MutexGuard<'_, Log> {
  log.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Records the drop of a job that never ran, and runs `on_drop` then.
struct Tracked {
  id: u32,
  ran: bool,
  log: SharedLog,
  on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl Drop for Tracked {
  fn drop(&mut self) {
    if self.ran {
      return;
    }
    lock(&self.log).dropped.insert(self.id);
    if let Some(on_drop) = self.on_drop.take() {
      on_drop();
    }
  }
}

fn job(
  id: u32,
  log: &SharedLog,
  on_drop: Option<Box<dyn FnOnce() + Send>>,
  body: impl FnOnce() + Send + 'static,
) -> DeadLetterJob {
  let mut tracked = Tracked { id, ran: false, log: Arc::clone(log), on_drop };
  Box::new(move || {
    tracked.ran = true;
    lock(&tracked.log).events.push(10 * id + 1);
    body();
    lock(&tracked.log).events.push(10 * id + 2);
  })
}

struct Replay {
  trampoline: Arc<SenderThreadTrampoline>,
  log: SharedLog,
  next: u32,
  panics: u32,
}

impl Replay {
  fn new() -> Self {
    Self { trampoline: Arc::new(SenderThreadTrampoline::new()), log: SharedLog::default(), next: 0, panics: 0 }
  }

  fn outermost(&mut self, job: DeadLetterJob) {
    let trampoline = Arc::clone(&self.trampoline);
    if catch_unwind(AssertUnwindSafe(move || trampoline.run(job))).is_err() {
      self.panics += 1;
    }
  }

  fn run_flat(&mut self) {
    self.next += 1;
    let job = job(self.next, &self.log, None, || {});
    self.outermost(job);
  }

  fn run_nesting(&mut self) {
    let (a, b, c) = (self.next + 1, self.next + 2, self.next + 3);
    self.next = c;
    let nested = [job(b, &self.log, None, || {}), job(c, &self.log, None, || {})];
    let trampoline = Arc::clone(&self.trampoline);
    let outer = job(a, &self.log, None, move || {
      for nested in nested {
        trampoline.run(nested);
      }
    });
    self.outermost(outer);
  }

  fn run_panicking(&mut self, reentrant_drop: bool) {
    let (a, b) = (self.next + 1, self.next + 2);
    self.next = if reentrant_drop { a + 2 } else { b };
    let on_drop: Option<Box<dyn FnOnce() + Send>> = reentrant_drop.then(|| {
      let trampoline = Arc::clone(&self.trampoline);
      let again = job(a + 2, &self.log, None, || {});
      let on_drop: Box<dyn FnOnce() + Send> = Box::new(move || trampoline.run(again));
      on_drop
    });
    let queued = job(b, &self.log, on_drop, || {});
    let trampoline = Arc::clone(&self.trampoline);
    let outer = job(a, &self.log, None, move || {
      trampoline.run(queued);
      panic!("job {a} panics on purpose");
    });
    self.outermost(outer);
  }

  fn step(&mut self, action: &str) {
    match action {
      | "runFlat" => self.run_flat(),
      | "runNesting" => self.run_nesting(),
      | "runPanicking" => self.run_panicking(false),
      | "runPanickingReentrantDrop" => self.run_panicking(true),
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_dead_letter_trampoline trace: {other}"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Observed) -> Result<(), Diverged> {
    let log = lock(&self.log);
    let actual =
      Observed { events: log.events.clone(), dropped: log.dropped.iter().copied().collect(), panics: self.panics };
    if &actual != expected {
      return Err(Diverged {
        step,
        action: action.to_owned(),
        detail: format!("expected {expected:?}, got {actual:?}"),
      });
    }
    Ok(())
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_dead_letter_trampoline_traces.json"))
    .expect("std_dead_letter_trampoline fixture decodes")
}

/// Replays `name` on a thread of its own, whose thread-local state is fresh.
fn replay(name: &'static str) -> Result<(), Diverged> {
  thread::spawn(move || {
    let traces = load_traces();
    let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
    let mut replay = Replay::new();
    for (index, row) in rows.iter().enumerate() {
      replay.step(&row.action);
      replay.check(index, &row.action, &row.s)?;
    }
    Ok(())
  })
  .join()
  .expect("the replay thread does not panic")
}

#[test]
fn std_dead_letter_trampoline_replays_positive_runs() {
  for run in ["nestedRunsAreFlattenedTest", "panicDropsQueuedAndRecoversTest", "droppedJobRunsAgainFromDropTest"] {
    replay(run)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {}", error.step, error.action, error.detail));
  }
}

#[test]
fn std_dead_letter_trampoline_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("nestedRunsInlineViolatesInvariantTest", "runNesting"),
    ("stuckAfterPanicViolatesInvariantTest", "runFlat"),
    ("dropInsideBorrowViolatesInvariantTest", "runPanickingReentrantDrop"),
  ] {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real trampoline"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {}", error.detail);
  }
}
