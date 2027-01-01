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
  sync::{Arc, Condvar, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_domain::executor::{QueueLeaveDecision, QueueRescue};
use fraktor_actor_port::Runnable;
use tokio::{
  runtime::Handle,
  sync::{futures::OwnedNotified, Notify},
  task,
};

use super::{drop_one_by_one::DropOneByOne, thread_starter::ThreadStarter};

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
  /// Rings for the lookout.
  alarm: Condvar,
  /// The runtime whose tasks the workers are, or `None` for workers with threads
  /// of their own.
  handle: Option<Handle>,
  /// Starts the thread that takes the place of the workers when the runtime ends.
  threads: Option<ThreadStarter>,
}

/// What the queue has for a worker.
pub(super) enum Next {
  Run(Runnable),
  Rest,
  Leave,
}

/// What the lookout finds after a round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Sight {
  /// A task waits.
  Waiting,
  Empty,
  /// All workers have left the runtime.
  Over,
}

struct QueueState {
  tasks: DropOneByOne<VecDeque<Runnable>>,
  closed: bool,
  /// The workers that have not left.
  workers: usize,
  resting: usize,
  running: usize,
  /// Whether the lookout sleeps until a task comes.
  dozing: bool,
  rescue: QueueRescue,
}

impl QueueState {
  /// Whether no worker is left that the runtime could keep waiting.
  fn needs_no_lookout(&self) -> bool {
    self.workers == 0 || self.rescue.is_reserved()
  }
}

impl RunQueue {
  /// A queue for `workers` workers, each of which has to [`leave`](Self::leave).
  pub(super) fn new(workers: usize, handle: Option<Handle>) -> Self {
    let state = QueueState {
      tasks: DropOneByOne::default(),
      closed: false,
      workers,
      resting: 0,
      running: 0,
      dozing: false,
      rescue: QueueRescue::Never,
    };
    Self { state: Mutex::new(state), bell: Arc::new(Notify::new()), alarm: Condvar::new(), handle, threads: None }
  }

  /// Lets a thread of `threads` take the place of the workers when they leave
  /// because the runtime has ended.
  pub(super) fn with_rescue(mut self, threads: ThreadStarter) -> Self {
    self.state.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner()).rescue = QueueRescue::Ready;
    self.threads = Some(threads);
    self
  }

  /// Takes `task`, rings a resting worker for it and wakes the lookout, or hands
  /// the task back once the queue is closed.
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
    let dozed = mem::take(&mut state.dozing);
    drop(state);
    if rings {
      self.ring();
    }
    if dozed {
      self.alarm.notify_all();
    }
    Ok(())
  }

  /// Notes that the run of the last task is over if the worker `has_run` one,
  /// and gives it the oldest task that waits, unless the workers can retire.
  pub(super) fn next(&self, has_run: bool) -> Next {
    let mut state = self.lock();
    if has_run {
      state.running -= 1;
    }
    if state.rescue.retires_workers(state.running) {
      return Next::Leave;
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
  /// worker found the queue empty, the queue has closed, or the workers can retire.
  pub(super) fn rest(&self, call: Pin<&mut OwnedNotified>) -> bool {
    let mut state = self.lock();
    if state.closed || state.rescue.retires_workers(state.running) || !state.tasks.is_empty() {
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
    self.wake_all(state);
  }

  fn wake_all(&self, mut state: MutexGuard<'_, QueueState>) {
    state.resting = 0;
    drop(state);
    self.bell.notify_waiters();
  }

  /// Whether every worker runs a task.
  pub(super) fn is_at_full_throttle(&self) -> bool {
    let state = self.lock();
    state.running >= state.workers
  }

  /// Marks the entered workers for retirement when their runtime ends first.
  /// If any task still runs, the last one to finish wakes the sleepers in `leave`.
  pub(super) fn retire(&self) {
    let mut state = self.lock();
    state.rescue = state.rescue.retire(state.closed);
    if state.rescue.retires_workers(state.running) {
      self.wake_all(state);
    }
  }

  /// Takes a worker off.
  ///
  /// Returns where to start a thread that takes the place of the workers, when the
  /// last one leaves because the runtime has ended. The queue counts the worker of
  /// that thread already. It asks only once, so when that thread does not start,
  /// its worker closes the queue.
  ///
  /// Without such a thread, the last worker closes the queue and drops the tasks
  /// that nobody is left to run.
  #[must_use = "the queue counts a worker for the thread that has to be started"]
  pub(super) fn leave(&self) -> Option<&ThreadStarter> {
    let mut state = self.lock();
    state.workers -= 1;
    match state.rescue.leave(state.workers, state.closed, state.tasks.len()) {
      | QueueLeaveDecision::LeaveToOthers => {
        if state.resting > 0 && state.rescue.retires_workers(state.running) {
          self.wake_all(state);
        }
        return None;
      },
      | QueueLeaveDecision::Rescue => {
        state.rescue = QueueRescue::Reserved;
        state.workers = 1;
        // The runtime may have dropped a worker that rested, or that had run a task.
        state.resting = 0;
        state.running = 0;
        drop(state);
        self.alarm.notify_all();
        return self.threads.as_ref();
      },
      | QueueLeaveDecision::Close => {},
    }
    state.closed = true;
    let orphans = mem::take(&mut state.tasks);
    drop(state);
    self.alarm.notify_all();
    drop(orphans);
    None
  }

  /// Whether all workers have left.
  pub(super) fn is_over(&self) -> bool {
    self.lock().workers == 0
  }

  /// Sleeps until a task is in the queue, and gives the workers `round` to take it.
  pub(super) fn watch(&self, round: Duration) -> Sight {
    let mut state = self.lock();
    state.dozing = state.tasks.is_empty();
    let awake = self.alarm.wait_while(state, |state| state.dozing && !state.needs_no_lookout());
    let state = awake.unwrap_or_else(|poisoned| poisoned.into_inner());
    let after = self.alarm.wait_timeout_while(state, round, |state| !state.needs_no_lookout());
    let (state, _) = after.unwrap_or_else(|poisoned| poisoned.into_inner());
    match (state.needs_no_lookout(), state.tasks.is_empty()) {
      | (true, _) => Sight::Over,
      | (false, true) => Sight::Empty,
      | (false, false) => Sight::Waiting,
    }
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
