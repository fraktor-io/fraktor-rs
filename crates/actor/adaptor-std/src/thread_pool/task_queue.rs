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

//! One queue of a [`ForkJoinExecutor`](super::ForkJoinExecutor), behind a lock
//! of its own.

use std::{
  collections::VecDeque,
  sync::{
    atomic::{AtomicU64, Ordering},
    Mutex, MutexGuard,
  },
};

use super::worker_loop::Task;

/// What [`TaskQueue::oldest`] says of an empty queue: later than every stamp.
pub(super) const NO_TASK: u64 = u64::MAX;

/// A task with its place in the order of the submissions.
struct Ticket {
  stamp: u64,
  task: Task,
}

/// The tasks of one queue, oldest first.
pub(super) struct TaskQueue {
  tickets: Mutex<VecDeque<Ticket>>,
  /// The stamp of the first ticket. Written inside the lock and read without
  /// it, so a reader takes it as a hint and asks the queue itself.
  oldest: AtomicU64,
}

/// A [`TaskQueue`] whose lock is held.
pub(super) struct LockedQueue<'a> {
  tickets: MutexGuard<'a, VecDeque<Ticket>>,
  oldest: &'a AtomicU64,
}

impl TaskQueue {
  pub(super) const fn new() -> Self {
    Self { tickets: Mutex::new(VecDeque::new()), oldest: AtomicU64::new(NO_TASK) }
  }

  pub(super) fn lock(&self) -> LockedQueue<'_> {
    let tickets = self.tickets.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    LockedQueue { tickets, oldest: &self.oldest }
  }

  /// The stamp of the first task, or [`NO_TASK`], as of some moment ago.
  pub(super) fn oldest(&self) -> u64 {
    self.oldest.load(Ordering::Relaxed)
  }
}

impl LockedQueue<'_> {
  pub(super) fn len(&self) -> usize {
    self.tickets.len()
  }

  pub(super) fn push(&mut self, stamp: u64, task: Task) {
    self.tickets.push_back(Ticket { stamp, task });
    self.publish_oldest();
  }

  /// Takes the first task, unless it is younger than `latest`.
  pub(super) fn pop_oldest(&mut self, latest: u64) -> Option<Task> {
    let ticket = self.tickets.pop_front_if(|ticket| ticket.stamp <= latest);
    self.publish_oldest();
    ticket.map(|ticket| ticket.task)
  }

  pub(super) fn pop_newest(&mut self) -> Option<Task> {
    let ticket = self.tickets.pop_back();
    self.publish_oldest();
    ticket.map(|ticket| ticket.task)
  }

  /// Takes the task with this stamp back out, wherever it stands. Only the
  /// stamps of the outside queue are unique: a worker's tasks may share one, and
  /// this could then take another task of its lane. It never has to, because a
  /// worker that submits is live, and a summon fails only without a live worker.
  pub(super) fn withdraw(&mut self, stamp: u64) -> Option<Task> {
    let place = self.tickets.iter().position(|ticket| ticket.stamp == stamp)?;
    let ticket = self.tickets.remove(place);
    self.publish_oldest();
    ticket.map(|ticket| ticket.task)
  }

  fn publish_oldest(&self) {
    let oldest = self.tickets.front().map_or(NO_TASK, |ticket| ticket.stamp);
    self.oldest.store(oldest, Ordering::Relaxed);
  }
}
