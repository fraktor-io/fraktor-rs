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

//! The queue that the workers of one executor share.

use core::pin::Pin;
use std::{
  collections::VecDeque,
  mem,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_actor_port::Runnable;
use tokio::{
  runtime::Handle,
  sync::{futures::OwnedNotified, Notify},
  task,
};

#[cfg(test)]
#[path = "run_queue_test.rs"]
mod tests;

/// The queue of an executor, and which of its workers rest.
///
/// A worker counts as resting exactly while its call is registered with `bell`:
/// both happen in one section of the lock. So a submission that takes one off
/// `resting` rings a worker that rests, and never one that is busy.
///
/// Tasks run and drop outside the lock, because either may submit again.
pub(super) struct RunQueue {
  state: Mutex<QueueState>,
  bell: Arc<Notify>,
  /// The runtime whose tasks the workers are, or `None` for a worker with a
  /// thread of its own.
  handle: Option<Handle>,
}

/// What the queue has for a worker.
pub(super) enum Next {
  Run(Runnable),
  Rest,
  Leave,
}

struct QueueState {
  tasks: VecDeque<Runnable>,
  closed: bool,
  /// The workers that have not left.
  workers: usize,
  resting: usize,
  running: usize,
}

impl RunQueue {
  /// A queue for `workers` workers, each of which has to [`leave`](Self::leave).
  pub(super) fn new(workers: usize, handle: Option<Handle>) -> Self {
    let state = QueueState { tasks: VecDeque::new(), closed: false, workers, resting: 0, running: 0 };
    Self { state: Mutex::new(state), bell: Arc::new(Notify::new()), handle }
  }

  /// Takes `task` and rings a resting worker for it, or hands it back once the
  /// queue is closed.
  pub(super) fn push(&self, task: Runnable) -> Result<(), Runnable> {
    let mut state = self.lock();
    if state.closed {
      return Err(task);
    }
    state.tasks.push_back(task);
    let rings = state.resting > 0;
    if rings {
      state.resting -= 1;
    }
    drop(state);
    if rings {
      self.ring();
    }
    Ok(())
  }

  /// Notes that the run of the last task is over if the worker `has_run` one,
  /// and gives it the oldest task that waits.
  pub(super) fn next(&self, has_run: bool) -> Next {
    let mut state = self.lock();
    if has_run {
      state.running -= 1;
    }
    match state.tasks.pop_front() {
      | Some(task) => {
        state.running += 1;
        Next::Run(task)
      },
      | None if state.closed => Next::Leave,
      | None => Next::Rest,
    }
  }

  /// Registers `call` for the next ring, unless a task has arrived since the
  /// worker found the queue empty, or the queue has been closed.
  pub(super) fn rest(&self, call: Pin<&mut OwnedNotified>) -> bool {
    let mut state = self.lock();
    if state.closed || !state.tasks.is_empty() {
      return false;
    }
    call.enable();
    state.resting += 1;
    true
  }

  /// A call that a worker can [`rest`](Self::rest) with.
  pub(super) fn call(&self) -> OwnedNotified {
    Arc::clone(&self.bell).notified_owned()
  }

  /// Refuses every later task and wakes the resting workers, so that they leave
  /// once the queue is empty.
  pub(super) fn close(&self) {
    let mut state = self.lock();
    state.closed = true;
    state.resting = 0;
    drop(state);
    self.bell.notify_waiters();
  }

  /// Whether every worker runs a task.
  pub(super) fn is_at_full_throttle(&self) -> bool {
    let state = self.lock();
    state.running >= state.workers
  }

  /// Takes a worker off. The last one closes the queue and drops the tasks that
  /// nobody is left to run, as when the runtime ends before the system.
  pub(super) fn leave(&self) {
    let mut state = self.lock();
    state.workers -= 1;
    if state.workers > 0 {
      return;
    }
    state.closed = true;
    let orphans = mem::take(&mut state.tasks);
    drop(state);
    drop(orphans);
  }

  /// Wakes one resting worker.
  ///
  /// A wake-up from inside a Tokio task puts the worker into a slot of the
  /// calling thread that no other thread takes work from, so it would wait for
  /// a caller that blocks. An empty task takes that slot and moves the worker to
  /// the queue of the thread, which the others do take work from.
  fn ring(&self) {
    self.bell.notify_one();
    if let Some(handle) = self.handle.as_ref().filter(|_| task::try_id().is_some()) {
      drop(handle.spawn(async {}));
    }
  }

  // Nothing foreign runs inside the lock, so a poisoned one is still intact.
  fn lock(&self) -> MutexGuard<'_, QueueState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}
