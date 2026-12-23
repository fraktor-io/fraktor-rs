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

//! The queues and the sleeping workers of a
//! [`ForkJoinExecutor`](super::ForkJoinExecutor), all behind its one lock.

use std::collections::VecDeque;

use super::fork_join_decision::{next_streak, prefers_local, wakes_peer};
use super::worker_loop::Task;

#[cfg(test)]
#[path = "fork_join_state_test.rs"]
mod tests;

/// A task with its place in the order of all submissions.
type Ticket = (u64, Task);

/// What one worker owns: the tasks its callbacks submitted, how many of them
/// it claimed in a row, and whether its first thread has come for a task.
#[derive(Default)]
struct Slot {
  local: VecDeque<Ticket>,
  streak: usize,
  arrived: bool,
}

/// The state of a [`ForkJoinExecutor`](super::ForkJoinExecutor). Each method
/// is one step of `crates/actor/adaptor-std/specs/std_fork_join_executor.qnt`
/// and runs under the executor's lock.
pub(super) struct ForkJoinState {
  slots: Vec<Slot>,
  outside: VecDeque<Ticket>,
  submitted: u64,
  /// The tasks that wait in all the queues.
  pending: usize,
  /// The tasks that wait in the slots' queues.
  pending_local: usize,
  asleep: usize,
  signalled: usize,
  /// The workers whose first thread has not come for a task yet, and those
  /// whose thread has ended after the shutdown.
  absent: usize,
  shutdown: bool,
}

impl ForkJoinState {
  pub(super) fn new(workers: usize) -> Self {
    Self {
      slots: (0..workers).map(|_| Slot::default()).collect(),
      outside: VecDeque::new(),
      submitted: 0,
      pending: 0,
      pending_local: 0,
      asleep: 0,
      signalled: 0,
      absent: workers,
      shutdown: false,
    }
  }

  pub(super) const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  pub(super) const fn shut_down(&mut self) {
    self.shutdown = true;
  }

  /// Whether a worker is still needed: the executor takes tasks, or tasks
  /// wait.
  pub(super) const fn needs_workers(&self) -> bool {
    !self.shutdown || self.pending > 0
  }

  /// Whether every worker has a task or is on its way to one.
  pub(super) const fn is_at_full_throttle(&self) -> bool {
    self.asleep + self.absent == 0
  }

  /// Counts the worker `slot`, whose thread comes for a task, as present. The
  /// thread that replaces a panicked one takes over a present worker.
  pub(super) fn arrive(&mut self, slot: usize) {
    if !self.slots[slot].arrived {
      self.slots[slot].arrived = true;
      self.absent -= 1;
    }
  }

  /// Counts the worker `slot`, whose thread ends after the shutdown, as absent
  /// until another thread arrives for it.
  pub(super) fn leave(&mut self, slot: usize) {
    self.slots[slot].arrived = false;
    self.absent += 1;
  }

  /// Queues `task`, submitted by a callback of the worker `origin` or from
  /// outside the pool. Returns whether to notify a sleeping worker.
  pub(super) fn enqueue(&mut self, origin: Option<usize>, task: Task) -> bool {
    self.submitted += 1;
    let ticket = (self.submitted, task);
    match origin {
      | Some(slot) => {
        self.slots[slot].local.push_back(ticket);
        self.pending_local += 1;
      },
      | None => self.outside.push_back(ticket),
    }
    self.pending += 1;
    let wakes = wakes_peer(self.pending, self.asleep, self.signalled);
    if wakes {
      self.asleep -= 1;
      self.signalled += 1;
    }
    wakes
  }

  /// Takes the next task of the worker `slot`: the oldest of its own queue,
  /// or the oldest of all the others. Returns `None` when no task waits.
  ///
  /// It wakes nobody: each task that waits beside a sleeping worker has had
  /// its signal when it was queued.
  pub(super) fn claim(&mut self, slot: usize) -> Option<Task> {
    let own = self.slots[slot].local.len();
    let local = prefers_local(own, self.pending - own, self.slots[slot].streak);
    let source = if local { Some(slot) } else { self.oldest_foreign(slot) };
    let (_, task) = match source {
      | Some(from) => {
        let ticket = self.slots[from].local.pop_front()?;
        self.pending_local -= 1;
        ticket
      },
      | None => self.outside.pop_front()?,
    };
    self.pending -= 1;
    self.slots[slot].streak = next_streak(self.slots[slot].streak, local);
    Some(task)
  }

  /// Counts the worker `slot`, which found no task, among the sleeping ones.
  pub(super) fn fall_asleep(&mut self, slot: usize) {
    self.slots[slot].streak = 0;
    self.asleep += 1;
  }

  /// Whether a sleeping worker sleeps on: no signal is left to answer, and
  /// the executor takes tasks.
  pub(super) const fn keeps_sleeping(&self) -> bool {
    self.signalled == 0 && !self.shutdown
  }

  /// Counts a sleeping worker as awake. It answers the signal, if there is
  /// one, or was woken by the shutdown.
  pub(super) const fn wake_up(&mut self) {
    if self.signalled > 0 {
      self.signalled -= 1;
    } else {
      self.asleep -= 1;
    }
  }

  /// The slot whose queue starts with the oldest task that is not in the
  /// queue of `slot`, or `None` when that task waits outside.
  fn oldest_foreign(&self, slot: usize) -> Option<usize> {
    if self.pending_local == self.slots[slot].local.len() {
      return None;
    }
    let outside = self.outside.front().map_or(u64::MAX, |(order, _)| *order);
    let peers = self.slots.iter().enumerate().filter(|(peer, _)| *peer != slot);
    let heads = peers.filter_map(|(peer, theirs)| theirs.local.front().map(|(order, _)| (*order, peer)));
    heads.min().filter(|(order, _)| *order < outside).map(|(_, peer)| peer)
  }
}
