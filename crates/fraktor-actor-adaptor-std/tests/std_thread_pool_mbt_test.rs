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

//! Replays the named runs of `crates/fraktor-actor-adaptor-std/specs/std_thread_pool.qnt`
//! from `std_thread_pool_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_thread_pool`) on a real
//! one-thread [`ThreadPoolExecutor`] and a real [`StdThreadFactory`] (#2176).
//!
//! Each task records the number of the pool thread that runs it, then waits
//! at its own gate until `release` opens it; a `Panics` task then panics, a
//! `Reenters` task calls `execute` on its own pool for the next task. The
//! factory's threads record the number in their names. After each step the
//! replay waits until the real pool reaches the model's state or a limit
//! passes, then lets it settle, so a thread that goes further than the
//! model is seen too.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real pool at the step that shows the mistake.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::{thread_pool::ThreadPoolExecutor, StdThreadFactory};
use fraktor_actor_port::{DispatcherExecutor, ThreadFactory};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

const CONVERGE: Duration = Duration::from_secs(3);
const SETTLE: Duration = Duration::from_millis(100);
/// The window the last step of a negative control gives the real side, so a
/// slow thread cannot hide the divergence.
const NEGATIVE_WINDOW: Duration = Duration::from_millis(1500);
const POLL: Duration = Duration::from_millis(5);
const TASKS: u32 = 3;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  running: u32,
  ran_on: Vec<u32>,
  done: Vec<u32>,
  rejected: Vec<u32>,
  factory_names: Vec<u32>,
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

/// What the real threads report.
#[derive(Default)]
struct Log {
  started: BTreeMap<u32, u32>,
  done: BTreeSet<u32>,
  panicked: BTreeSet<u32>,
  rejected: BTreeSet<u32>,
  factory_names: BTreeSet<u32>,
}

type SharedLog = Arc<Mutex<Log>>;

fn lock(log: &SharedLog) -> MutexGuard<'_, Log> {
  log.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The number at the end of the current thread's name, `<name>-<n>`.
fn thread_number() -> u32 {
  let current = thread::current();
  let name = current.name().expect("the pool names its threads");
  name.rsplit('-').next().and_then(|number| number.parse().ok()).expect("a thread name ends in its number")
}

#[derive(Clone, Copy)]
enum Kind {
  Plain,
  Panics,
  Reenters,
}

struct Replay {
  window: Duration,
  pool: Option<Arc<ThreadPoolExecutor>>,
  factory: Arc<StdThreadFactory>,
  log: SharedLog,
  gates: BTreeMap<u32, Sender<()>>,
  next: u32,
  rejected: BTreeSet<u32>,
}

impl Replay {
  fn new() -> Self {
    Self {
      window: dilated(SETTLE),
      pool: Some(Arc::new(ThreadPoolExecutor::new("mbt-pool", NonZeroUsize::MIN))),
      factory: Arc::new(StdThreadFactory::new("mbt-factory")),
      log: SharedLog::default(),
      gates: BTreeMap::new(),
      next: 0,
      rejected: BTreeSet::new(),
    }
  }

  fn pool(&self) -> &Arc<ThreadPoolExecutor> {
    self.pool.as_ref().expect("the pool is not dropped yet")
  }

  fn gate(&mut self, id: u32) -> Receiver<()> {
    let (open, gate) = channel();
    self.gates.insert(id, open);
    gate
  }

  fn task(
    &self,
    id: u32,
    kind: Kind,
    gate: Receiver<()>,
    inner: Option<(u32, Receiver<()>)>,
  ) -> Box<dyn FnOnce() + Send> {
    let log = Arc::clone(&self.log);
    let pool = Arc::downgrade(self.pool());
    let inner_task = inner.map(|(inner_id, inner_gate)| (inner_id, self.task(inner_id, Kind::Plain, inner_gate, None)));
    Box::new(move || {
      lock(&log).started.insert(id, thread_number());
      // A closed gate (the replay ended) opens it too.
      gate.recv().unwrap_or(());
      match kind {
        | Kind::Plain => {},
        | Kind::Panics => {
          lock(&log).panicked.insert(id);
          panic!("task {id} panics on purpose");
        },
        | Kind::Reenters => {
          let (inner_id, inner_task) = inner_task.expect("a re-entering task carries the next one");
          let accepted = pool.upgrade().is_some_and(|pool| pool.execute(inner_task).is_ok());
          if !accepted {
            lock(&log).rejected.insert(inner_id);
          }
        },
      }
      lock(&log).done.insert(id);
    })
  }

  fn execute(&mut self, kind: Kind) {
    let id = self.next + 1;
    let gate = self.gate(id);
    let inner = matches!(kind, Kind::Reenters).then(|| (id + 1, self.gate(id + 1)));
    self.next = if inner.is_some() { id + 1 } else { id };
    let task = self.task(id, kind, gate, inner);
    if self.pool().execute(task).is_err() {
      self.rejected.insert(id);
    }
  }

  fn release(&mut self) {
    let running = self.actual().running;
    if let Some(open) = self.gates.remove(&running) {
      open.send(()).unwrap_or(());
    }
  }

  fn factory_spawn(&self, nested: bool) {
    let log = Arc::clone(&self.log);
    let factory = Arc::clone(&self.factory);
    self.factory.spawn(Box::new(move || {
      lock(&log).factory_names.insert(thread_number());
      if nested {
        let inner_log = Arc::clone(&log);
        factory.spawn(Box::new(move || {
          lock(&inner_log).factory_names.insert(thread_number());
        }));
      }
    }));
  }

  fn step(&mut self, action: &str) {
    match action {
      | "execute(Plain)" => self.execute(Kind::Plain),
      | "execute(Panics)" => self.execute(Kind::Panics),
      | "execute(Reenters)" => self.execute(Kind::Reenters),
      | "release" => self.release(),
      | "shutdownPool" => self.pool().shutdown(),
      | "dropPool" => drop(self.pool.take()),
      | "factorySpawn" => self.factory_spawn(false),
      | "factorySpawnNested" => self.factory_spawn(true),
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_thread_pool trace: {other}"),
    }
  }

  fn actual(&self) -> Observed {
    let log = lock(&self.log);
    let running =
      log.started.keys().copied().find(|id| !log.done.contains(id) && !log.panicked.contains(id)).unwrap_or(0);
    Observed {
      running,
      ran_on: (1..=TASKS).map(|id| log.started.get(&id).copied().unwrap_or(0)).collect(),
      done: log.done.iter().copied().collect(),
      rejected: log.rejected.union(&self.rejected).copied().collect(),
      factory_names: log.factory_names.iter().copied().collect(),
    }
  }

  /// Waits until the real pool reaches `expected`, and stays there for a
  /// while, or until the limit passes.
  fn converge(&self, expected: &Observed) -> Observed {
    let limit = Instant::now() + dilated(CONVERGE);
    loop {
      let actual = self.actual();
      if &actual == expected {
        thread::sleep(self.window);
        let settled = self.actual();
        if &settled == expected || Instant::now() >= limit {
          return settled;
        }
      } else if Instant::now() >= limit {
        return actual;
      } else {
        thread::sleep(dilated(POLL));
      }
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Observed) -> Result<(), Diverged> {
    let actual = self.converge(expected);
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

impl Drop for Replay {
  fn drop(&mut self) {
    // Closing every gate lets each waiting task end; the pool then shuts down.
    self.gates.clear();
    drop(self.pool.take());
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_thread_pool_traces.json")).expect("std_thread_pool fixture decodes")
}

fn replay(name: &str, negative: bool) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    if negative && index + 1 == rows.len() {
      replay.window = dilated(NEGATIVE_WINDOW);
    }
    replay.step(&row.action);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn std_thread_pool_replays_positive_runs() {
  for run in [
    "tasksRunInOrderOnOneThreadTest",
    "panicReplacesThreadTest",
    "shutdownDrainsQueuedTasksTest",
    "dropDrainsQueuedTasksTest",
    "reentrantExecuteQueuesTaskTest",
    "factoryNamesThreadsFromOneTest",
  ] {
    replay(run, false)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {}", error.step, error.action, error.detail));
  }
}

#[test]
fn std_thread_pool_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("dropQueuedOnShutdownViolatesInvariantTest", "release"),
    ("acceptAfterShutdownViolatesInvariantTest", "execute(Plain)"),
    ("noReplacementAfterPanicViolatesInvariantTest", "release"),
    ("reentrantExecuteBlocksViolatesInvariantTest", "release"),
    ("factoryCountsFromZeroViolatesInvariantTest", "factorySpawn"),
  ] {
    let error = replay(run, true).expect_err(&format!("broken run {run} must diverge from the real pool"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {}", error.detail);
  }
}
