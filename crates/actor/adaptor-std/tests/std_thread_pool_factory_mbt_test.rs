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

//! Replays the named runs of `crates/actor/adaptor-std/specs/std_thread_pool_factory.qnt`
//! from `std_thread_pool_factory_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_thread_pool_factory`) on a real
//! [`ThreadPoolExecutorFactory`] and the real pools it makes (#1212).

use std::{
  collections::BTreeMap,
  num::NonZeroUsize,
  sync::{mpsc::channel, Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutor, DispatcherExecutorFactory, Runnable,
};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

/// How long the task one past the expected capacity gets to start wrongly.
/// A pool that runs it in that time has a thread more than the model says.
const BLOCKED_GRACE: Duration = Duration::from_millis(300);
/// How long each task the model expects to run at once gets to start.
const START_LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  threads: usize,
  pools: usize,
  capacity: usize,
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
  model: Observed,
  real: Observed,
}

struct Replay {
  factory: Option<ThreadPoolExecutorFactory>,
  pools: usize,
  capacity: usize,
}

/// A gate the counted tasks block on until the replay opens it.
#[derive(Default)]
struct Gate {
  open: Mutex<bool>,
  opened: Condvar,
}

impl Gate {
  fn pass(&self) {
    let open = self.open.lock().unwrap_or_else(|poison| poison.into_inner());
    drop(self.opened.wait_while(open, |open| !*open).unwrap_or_else(|poison| poison.into_inner()));
  }

  fn open(&self) {
    *self.open.lock().unwrap_or_else(|poison| poison.into_inner()) = true;
    self.opened.notify_all();
  }
}

/// Counts how many tasks `executor` runs at once. It hands the pool one task
/// more than `expected`, all blocked on one gate: `expected` of them must
/// start within `START_LIMIT` each, and the one more must not start within
/// `BLOCKED_GRACE`. The count is exact up to `expected + 1`.
fn capacity(executor: &dyn DispatcherExecutor, expected: usize) -> usize {
  let gate = Arc::new(Gate::default());
  let (started, starts) = channel();
  for _ in 0..=expected {
    let gate = Arc::clone(&gate);
    let started = started.clone();
    executor
      .execute(Runnable::new(move || {
        started.send(()).unwrap_or(());
        gate.pass();
      }))
      .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  }
  let mut running = 0;
  while running < expected && starts.recv_timeout(dilated(START_LIMIT)).is_ok() {
    running += 1;
  }
  if running == expected && starts.recv_timeout(dilated(BLOCKED_GRACE)).is_ok() {
    running += 1;
  }
  gate.open();
  executor.shutdown();
  running
}

fn size(text: &str) -> NonZeroUsize {
  let digits = text.trim_end_matches(')').rsplit(['(', ' ']).next().unwrap_or_default();
  NonZeroUsize::new(digits.parse().expect("a size in the action")).expect("a size of at least one")
}

impl Replay {
  fn new() -> Self {
    Self { factory: None, pools: 0, capacity: 0 }
  }

  fn factory(&self) -> &ThreadPoolExecutorFactory {
    self.factory.as_ref().expect("the trace starts by making the factory")
  }

  fn made(&mut self, executor: Box<dyn DispatcherExecutor>, expected: &Observed) {
    self.pools += 1;
    self.capacity = capacity(&*executor, expected.capacity);
  }

  fn step(&mut self, action: &str, expected: &Observed) {
    let name = format!("factory-mbt-{}", self.pools + 1);
    match action {
      | "initBlockingIo(Fixed)" | "initBlockingIo(BlockingIoEight)" => {
        self.factory = Some(ThreadPoolExecutorFactory::default_blocking_io_dispatcher());
      },
      | other if other.starts_with("initWith(") => self.factory = Some(ThreadPoolExecutorFactory::new(size(other))),
      | "create" => self.made(self.factory().create(&name), expected),
      | "createPinned" => self.made(self.factory().create_pinned(&name), expected),
      | "createWithEmptySettings" => {
        self.made(self.factory().create_with_settings(&name, &ExecutorSettings::empty()), expected)
      },
      | other if other.starts_with("createWithFixedSize(") => {
        let settings =
          ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(size(other).get());
        self.made(self.factory().create_with_settings(&name, &settings), expected)
      },
      | other => panic!("unknown action in std_thread_pool_factory trace: {other}"),
    }
  }

  fn observed(&self) -> Observed {
    Observed { threads: self.factory().threads().get(), pools: self.pools, capacity: self.capacity }
  }
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(include_str!("std_thread_pool_factory_traces.json"))
    .expect("std_thread_pool_factory fixture decodes");
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (step, row) in rows.iter().enumerate() {
    replay.step(&row.action, &row.s);
    let real = replay.observed();
    if real != row.s {
      return Err(Diverged { step, action: row.action.clone(), model: row.s.clone(), real });
    }
  }
  Ok(())
}

#[test]
fn std_thread_pool_factory_replays_positive_runs() {
  for run in [
    "aFactoryMakesPoolsOfItsThreadsTest",
    "aPinnedPoolHasOneThreadTest",
    "aFixedPoolSizeSetsThePoolTest",
    "theBlockingIoFactoryHasSixteenThreadsTest",
  ] {
    replay(run).unwrap_or_else(|error| {
      panic!("{run} diverged at step {} ({}): model {:?}, real {:?}", error.step, error.action, error.model, error.real)
    });
  }
}

#[test]
fn std_thread_pool_factory_rejects_negative_control_runs() {
  // Each broken run must diverge from the real factory at the step that makes
  // the broken size: the threads it reads back at the start, or the number of
  // tasks the pool of the next step runs at once (one more than the model
  // says when the real pool is larger).
  for (run, step, action, model, real) in [
    ("threadsOffByOneViolatesInvariantTest", 0, "initWith(ThreadsOffByOne, 2)", (3, 0), (2, 0)),
    ("blockingIoEightViolatesInvariantTest", 0, "initBlockingIo(BlockingIoEight)", (8, 0), (16, 0)),
    ("createOneThreadViolatesInvariantTest", 1, "create", (3, 1), (3, 2)),
    ("pinnedKeepsThreadsViolatesInvariantTest", 1, "createPinned", (3, 3), (3, 1)),
    ("settingsIgnoredViolatesInvariantTest", 1, "createWithFixedSize(3)", (1, 1), (1, 2)),
    ("emptySettingsPinnedViolatesInvariantTest", 1, "createWithEmptySettings", (2, 1), (2, 2)),
  ] {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real factory"));
    assert_eq!((error.step, error.action.as_str()), (step, action), "unexpected divergence for {run}: {error:?}");
    assert_eq!((error.model.threads, error.model.capacity), model, "{run}: {error:?}");
    assert_eq!((error.real.threads, error.real.capacity), real, "{run}: {error:?}");
  }
}
