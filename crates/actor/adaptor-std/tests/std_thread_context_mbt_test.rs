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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_thread_context_contract.qnt`
//! from `std_thread_context_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_thread_context`) on the real
//! [`StdExecutionHost`], [`RandomIdGenerator`] and [`StdLockFactory`] (#2176).
//!
//! Threads 1 and 2 of the model are two threads of the replay that run its
//! commands in order. Context ids are compared by first appearance, because
//! the counter behind them is shared by the whole process. `holdLock` makes
//! thread 1 enter a section and wait in it until `releaseLock`;
//! `tryFromOther` tries the lock on thread 2. `drawIds` draws identifiers on
//! a fresh thread, whose thread-local state is seeded on the first draw.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real adaptors at the step that shows the mistake.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fraktor_actor_adaptor_std::id::RandomIdGenerator;
use fraktor_actor_adaptor_std::{StdExecutionHost, StdLockFactory};
use fraktor_actor_port::id::{IdGenerator, IdGeneratorPolicy};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_actor_port::ExecutionHost;
use serde::Deserialize;

mod test_support;
use test_support::dilated;

const DRAWS: usize = 8;
const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  contexts: Vec<usize>,
  draws: String,
  sections: usize,
  last_try: String,
  held: bool,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Observed,
}

/// A field where the real adaptors left the model: its name, the model's
/// value and the real one.
type FieldDiff = (&'static str, String, String);

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  fields: Vec<FieldDiff>,
}

type Command = Box<dyn FnOnce() + Send>;

/// A thread that runs the commands it is sent, in order.
struct Worker {
  commands: Option<Sender<Command>>,
  handle: Option<JoinHandle<()>>,
}

impl Worker {
  fn start() -> Self {
    let (commands, received) = channel::<Command>();
    let handle = thread::spawn(move || {
      for command in received {
        command();
      }
    });
    Self { commands: Some(commands), handle: Some(handle) }
  }

  /// Runs `command` on the worker without waiting for it.
  fn send(&self, command: Command) {
    self.commands.as_ref().expect("the worker runs").send(command).expect("the worker listens");
  }

  /// Runs `command` on the worker and returns what it returns.
  fn call<T: Send + 'static>(&self, command: impl FnOnce() -> T + Send + 'static) -> T {
    let (result_tx, result_rx) = channel();
    self.send(Box::new(move || result_tx.send(command()).expect("the replay waits for the result")));
    result_rx.recv_timeout(dilated(WAIT)).expect("the worker answers")
  }
}

impl Drop for Worker {
  fn drop(&mut self) {
    drop(self.commands.take());
    if let Some(handle) = self.handle.take() {
      drop(handle.join());
    }
  }
}

struct Replay {
  lock: Arc<dyn RawLock>,
  sections: Arc<AtomicUsize>,
  held: Arc<AtomicBool>,
  release: Option<Sender<()>>,
  workers: [Worker; 2],
  classes: BTreeMap<usize, usize>,
  contexts: Vec<usize>,
  draws: &'static str,
  last_try: &'static str,
}

impl Replay {
  fn new() -> Self {
    let lock: Arc<dyn RawLock> = Arc::from(StdLockFactory.new_lock());
    Self {
      lock,
      sections: Arc::new(AtomicUsize::new(0)),
      held: Arc::new(AtomicBool::new(false)),
      release: None,
      workers: [Worker::start(), Worker::start()],
      classes: BTreeMap::new(),
      contexts: Vec::new(),
      draws: "NoDraws",
      last_try: "NoTry",
    }
  }

  fn context_on(&mut self, thread: usize) {
    let id = self.workers[thread - 1].call(|| StdExecutionHost.context_id().expect("a std thread has a context"));
    let next = self.classes.len();
    let class = *self.classes.entry(id).or_insert(next);
    self.contexts.push(class);
  }

  fn draw_ids(&mut self) {
    let ids = thread::spawn(|| {
      let generator = RandomIdGenerator::new(IdGeneratorPolicy::ThreadLocalRandom).expect("the policy is supported");
      (0..DRAWS).map(|_| generator.next_id().expect("a thread-local draw succeeds")).collect::<BTreeSet<i16>>()
    })
    .join()
    .expect("the drawing thread does not panic");
    self.draws = if ids.len() > 1 { "Varied" } else { "Frozen" };
  }

  /// Runs the section on a thread of its own and waits for it at most `WAIT`.
  /// A `try_lock` that waited for its own lock would never return; the
  /// replay then reports `Hung` and leaves the thread behind instead of
  /// joining it, so the test still ends.
  fn lock_with_reentrant_try(&mut self) {
    let lock = Arc::clone(&self.lock);
    let sections = Arc::clone(&self.sections);
    let (result_tx, result) = channel();
    drop(thread::spawn(move || {
      let inner = Arc::clone(&lock);
      let mut acquired = false;
      lock.lock(&mut || {
        acquired = inner.try_lock(&mut || {
          sections.fetch_add(1, Ordering::SeqCst);
        });
        sections.fetch_add(1, Ordering::SeqCst);
      });
      result_tx.send(acquired).unwrap_or(());
    }));
    self.last_try = match result.recv_timeout(dilated(WAIT)) {
      | Ok(true) => "Acquired",
      | Ok(false) => "Refused",
      | Err(_) => "Hung",
    };
  }

  fn panic_in_section(&self) {
    let lock = Arc::clone(&self.lock);
    let caught = StdExecutionHost.catch(&mut || {
      lock.lock(&mut || panic!("a section panics on purpose"));
    });
    assert!(caught.is_err(), "the host catches the section's panic");
  }

  fn hold_lock(&mut self) {
    let (release, gate) = channel::<()>();
    let (entered_tx, entered) = channel();
    let lock = Arc::clone(&self.lock);
    let sections = Arc::clone(&self.sections);
    let held = Arc::clone(&self.held);
    self.workers[0].send(Box::new(move || {
      let mut gate: Option<Receiver<()>> = Some(gate);
      lock.lock(&mut || {
        held.store(true, Ordering::SeqCst);
        entered_tx.send(()).expect("the replay waits for the section");
        if let Some(gate) = gate.take() {
          gate.recv().unwrap_or(());
        }
        held.store(false, Ordering::SeqCst);
        sections.fetch_add(1, Ordering::SeqCst);
      });
    }));
    entered.recv_timeout(dilated(WAIT)).expect("thread 1 enters the section");
    self.release = Some(release);
  }

  fn release_lock(&mut self) {
    drop(self.release.take());
    // Thread 1 has left the section once it answers its next command.
    self.workers[0].call(|| ());
  }

  fn try_from_other(&mut self) {
    let lock = Arc::clone(&self.lock);
    let sections = Arc::clone(&self.sections);
    let acquired = self.workers[1].call(move || {
      lock.try_lock(&mut || {
        sections.fetch_add(1, Ordering::SeqCst);
      })
    });
    self.last_try = if acquired { "Acquired" } else { "Refused" };
  }

  fn step(&mut self, action: &str) {
    match action {
      | "contextOn(1)" => self.context_on(1),
      | "contextOn(2)" => self.context_on(2),
      | "drawIds" => self.draw_ids(),
      | "lockWithReentrantTry" => self.lock_with_reentrant_try(),
      | "panicInSection" => self.panic_in_section(),
      | "holdLock" => self.hold_lock(),
      | "tryFromOther" => self.try_from_other(),
      | "releaseLock" => self.release_lock(),
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_thread_context trace: {other}"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Observed) -> Result<(), Diverged> {
    let actual = Observed {
      contexts: self.contexts.clone(),
      draws: String::from(self.draws),
      sections: self.sections.load(Ordering::SeqCst),
      last_try: String::from(self.last_try),
      held: self.held.load(Ordering::SeqCst),
    };
    let fields: Vec<FieldDiff> = [
      ("contexts", format!("{:?}", expected.contexts), format!("{:?}", actual.contexts)),
      ("draws", expected.draws.clone(), actual.draws.clone()),
      ("sections", expected.sections.to_string(), actual.sections.to_string()),
      ("lastTry", expected.last_try.clone(), actual.last_try.clone()),
      ("held", expected.held.to_string(), actual.held.to_string()),
    ]
    .into_iter()
    .filter(|(_, model, real)| model != real)
    .collect();
    if !fields.is_empty() {
      return Err(Diverged { step, action: action.to_owned(), fields });
    }
    Ok(())
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    // Let thread 1 leave a section it still holds before the workers end.
    drop(self.release.take());
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_thread_context_traces.json")).expect("std_thread_context fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    replay.step(&row.action);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn std_thread_context_replays_positive_runs() {
  for run in [
    "contextIsStablePerThreadTest",
    "threadLocalDrawsVaryTest",
    "reentrantTryIsRefusedTest",
    "heldLockRefusesOtherThreadTest",
    "panicLeavesLockUsableTest",
  ] {
    replay(run)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {:?}", error.step, error.action, error.fields));
  }
}

#[test]
fn std_thread_context_rejects_negative_control_runs() {
  // Each broken run must leave the real adaptors at its action, on the field
  // that shows the mistake, with the model's value and the real one.
  for (run, expected_action, field, model, real) in [
    ("sharedContextIdViolatesInvariantTest", "contextOn(2)", "contexts", "[0, 0]", "[0, 1]"),
    ("frozenRandomStateViolatesInvariantTest", "drawIds", "draws", "Frozen", "Varied"),
    ("tryIgnoresHolderViolatesInvariantTest", "tryFromOther", "lastTry", "Acquired", "Refused"),
    ("reentrantTryAcquiresViolatesInvariantTest", "lockWithReentrantTry", "lastTry", "Acquired", "Refused"),
    ("poisonRefusesViolatesInvariantTest", "lockWithReentrantTry", "sections", "0", "1"),
  ] {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real adaptors"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {:?}", error.fields);
    let expected = (field, String::from(model), String::from(real));
    assert!(error.fields.contains(&expected), "{run} must differ on {expected:?}, got {:?}", error.fields);
  }
}
