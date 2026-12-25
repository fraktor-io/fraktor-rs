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
//! `std_shutdown_hooks_traces.json` on the real [`ShutdownHookRegistry`] (#143).
//!
//! Replayed hooks block until `completeHooks`, so the `Running` phase is real:
//! the first trigger runs on its own thread, a second trigger runs on another
//! thread that must still be blocked, and `reentrantTrigger` asks a running
//! hook to call `run_hooks` itself.

use alloc::boxed::Box;
use core::time::Duration;
use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex, PoisonError, Weak,
  },
  thread::{self, JoinHandle},
  time::Instant,
};

use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId};
use serde::Deserialize;

use crate::{shutdown_hooks::shutdown_hook_registry::ShutdownHookRegistry, tests::dilated};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  in_progress: bool,
  completed: bool,
  registered_count: usize,
  executed_count: usize,
  last_rejected: bool,
  second_waiting: bool,
  reentrant_returned: bool,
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

/// What a blocked replay hook does next.
enum Command {
  Release,
  Reenter(mpsc::Sender<bool>),
}

struct Replay {
  registry: Arc<ShutdownHookRegistry>,
  slots: BTreeMap<usize, ShutdownHookId>,
  executed: Arc<AtomicUsize>,
  commands: mpsc::Sender<Command>,
  hook_commands: Arc<Mutex<mpsc::Receiver<Command>>>,
  first_trigger: Option<JoinHandle<bool>>,
  second_trigger: Option<JoinHandle<bool>>,
  blocked_hooks: usize,
  in_progress: bool,
  last_rejected: bool,
  reentrant_returned: bool,
}

fn wait_until(what: &str, done: impl Fn() -> bool) {
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while !done() {
    assert!(Instant::now() < deadline, "timed out waiting for {what}");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

fn join_finished(handle: Option<JoinHandle<bool>>, what: &str) {
  if let Some(handle) = handle {
    wait_until(what, || handle.is_finished());
    handle.join().expect("replay trigger thread");
  }
}

impl Replay {
  fn new() -> Self {
    let (commands, hook_commands) = mpsc::channel();
    Self {
      registry: Arc::new(ShutdownHookRegistry::new()),
      slots: BTreeMap::new(),
      executed: Arc::new(AtomicUsize::new(0)),
      commands,
      hook_commands: Arc::new(Mutex::new(hook_commands)),
      first_trigger: None,
      second_trigger: None,
      blocked_hooks: 0,
      in_progress: false,
      last_rejected: false,
      reentrant_returned: false,
    }
  }

  fn add_hook(&mut self, slot: usize) {
    let executed = Arc::clone(&self.executed);
    let commands = Arc::clone(&self.hook_commands);
    let registry = Arc::downgrade(&self.registry);
    let result = self.registry.add_hook(
      &format!("mbt-hook-{slot}"),
      Box::new(move || {
        executed.fetch_add(1, Ordering::AcqRel);
        run_blocked_hook(&commands, &registry);
      }),
    );
    match result {
      | Ok(id) => {
        self.slots.insert(slot, id);
        self.last_rejected = false;
      },
      | Err(ShutdownHookError::ShutdownInProgress) => {
        self.last_rejected = true;
      },
    }
  }

  fn remove_hook(&mut self, slot: usize) {
    let id = self.slots.get(&slot).copied().unwrap_or(ShutdownHookId::new(999));
    match self.registry.remove_hook(id) {
      | Ok(_) => {
        self.slots.remove(&slot);
        self.last_rejected = false;
      },
      | Err(ShutdownHookError::ShutdownInProgress) => {
        self.last_rejected = true;
      },
    }
  }

  /// Starts `run_hooks` on its own thread and waits until that thread is
  /// about to call it, so a later check sees the call and not the scheduler.
  fn spawn_trigger(&self) -> JoinHandle<bool> {
    let registry = Arc::clone(&self.registry);
    let (entered, entering) = mpsc::channel();
    let handle = thread::spawn(move || {
      entered.send(()).expect("report that the trigger thread runs");
      registry.run_hooks()
    });
    entering.recv_timeout(dilated(Duration::from_secs(5))).expect("trigger thread did not start in time");
    handle
  }

  fn trigger_shutdown(&mut self) {
    if self.in_progress {
      let second = self.spawn_trigger();
      thread::sleep(dilated(Duration::from_millis(100)));
      if second.is_finished() {
        second.join().expect("second trigger thread");
      } else {
        self.second_trigger = Some(second);
      }
    } else {
      let started = self.executed.load(Ordering::Acquire) + self.slots.len();
      self.blocked_hooks = self.slots.len();
      self.first_trigger = Some(self.spawn_trigger());
      wait_until("registered hooks to start", || self.executed.load(Ordering::Acquire) >= started);
      if self.blocked_hooks == 0 {
        join_finished(self.first_trigger.take(), "an empty shutdown run to finish");
      }
      self.in_progress = true;
      self.slots.clear();
    }
    self.last_rejected = false;
  }

  fn complete_hooks(&mut self) {
    for _ in 0..self.blocked_hooks {
      self.commands.send(Command::Release).expect("release a blocked hook");
    }
    self.blocked_hooks = 0;
    join_finished(self.first_trigger.take(), "the first trigger to return");
    join_finished(self.second_trigger.take(), "the second trigger to return");
  }

  fn reentrant_trigger(&mut self) {
    let (reply, returned) = mpsc::channel();
    self.commands.send(Command::Reenter(reply)).expect("ask a running hook to trigger");
    self.reentrant_returned = returned.recv_timeout(dilated(Duration::from_secs(1))).is_ok();
  }

  fn step(&mut self, action: &str) {
    match action {
      | "addHook(1)" => self.add_hook(1),
      | "addHook(2)" => self.add_hook(2),
      | "removeHook(1)" => self.remove_hook(1),
      | "removeHook(2)" => self.remove_hook(2),
      | "triggerShutdown" => self.trigger_shutdown(),
      | "completeHooks" => self.complete_hooks(),
      | "reentrantTrigger" => self.reentrant_trigger(),
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_shutdown_hooks trace: {other}"),
    }
  }

  fn observed(&self) -> Observed {
    Observed {
      in_progress: self.in_progress,
      completed: self.in_progress && self.first_trigger.as_ref().is_none_or(JoinHandle::is_finished),
      registered_count: self.slots.len(),
      executed_count: self.executed.load(Ordering::Acquire),
      last_rejected: self.last_rejected,
      second_waiting: self.second_trigger.as_ref().is_some_and(|handle| !handle.is_finished()),
      reentrant_returned: self.reentrant_returned,
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.complete_hooks();
  }
}

/// Blocks a running hook until the replay releases it, serving reentrant
/// triggers meanwhile.
fn run_blocked_hook(commands: &Mutex<mpsc::Receiver<Command>>, registry: &Weak<ShutdownHookRegistry>) {
  loop {
    let command = commands.lock().unwrap_or_else(PoisonError::into_inner).recv();
    match command {
      | Ok(Command::Reenter(reply)) => {
        let initiated = registry.upgrade().is_some_and(|registry| registry.run_hooks());
        reply.send(initiated).expect("the replay waits for the reentrant result");
      },
      | Ok(Command::Release) | Err(_) => return,
    }
  }
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("../../tests/std_shutdown_hooks_traces.json"))
      .expect("std_shutdown_hooks fixture decodes");
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (step, row) in rows.iter().enumerate() {
    replay.step(&row.action);
    let real = replay.observed();
    if real != row.s {
      return Err(Diverged { step, action: row.action.clone(), model: row.s, real });
    }
  }
  Ok(())
}

#[test]
fn std_shutdown_hooks_replays_positive_runs() {
  for run in
    ["addRemoveAndTriggerTest", "lateAddAndRemoveRejectedTest", "secondEntryWaitsTest", "reentrantTriggerReturnsTest"]
  {
    replay(run).unwrap_or_else(|error| {
      panic!("{run} diverged at step {} ({}): model {:?}, real {:?}", error.step, error.action, error.model, error.real)
    });
  }
}

/// An observed state after shutdown began: `(completed, registered, executed, rejected, waiting,
/// reentrant)`.
const fn started(state: (bool, usize, usize, bool, bool, bool)) -> Observed {
  let (completed, registered_count, executed_count, last_rejected, second_waiting, reentrant_returned) = state;
  Observed {
    in_progress: true,
    completed,
    registered_count,
    executed_count,
    last_rejected,
    second_waiting,
    reentrant_returned,
  }
}

#[test]
fn std_shutdown_hooks_rejects_negative_control_runs() {
  let controls = [
    (
      "allowLateAddViolatesInvariantTest",
      3,
      "addHook(2)",
      started((false, 1, 1, false, false, false)),
      started((false, 0, 1, true, false, false)),
    ),
    (
      "runCancelledHookDivergesTest",
      4,
      "triggerShutdown",
      started((false, 0, 2, false, false, false)),
      started((false, 0, 1, false, false, false)),
    ),
    (
      "runTwiceOnSecondTriggerDivergesTest",
      5,
      "triggerShutdown",
      started((true, 0, 4, false, false, false)),
      started((true, 0, 2, false, false, false)),
    ),
    (
      "runTwiceOneHookDivergesTest",
      4,
      "triggerShutdown",
      started((true, 0, 2, false, false, false)),
      started((true, 0, 1, false, false, false)),
    ),
    (
      "returnWithoutWaitingDivergesTest",
      3,
      "triggerShutdown",
      started((false, 0, 1, false, false, false)),
      started((false, 0, 1, false, true, false)),
    ),
    (
      "reentrantWaitsDivergesTest",
      3,
      "reentrantTrigger",
      started((false, 0, 1, false, false, false)),
      started((false, 0, 1, false, false, true)),
    ),
  ];
  for (run, step, action, model, real) in controls {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real registry"));
    assert_eq!(
      (error.step, error.action.as_str(), error.model, error.real),
      (step, action, model, real),
      "unexpected divergence for {run}"
    );
  }
}
