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

//! The reservations of the deadline timer, in the order of their time (#2408).

use alloc::collections::BTreeMap;
use core::time::Duration;
use std::time::Instant;

#[cfg(test)]
#[path = "deadline_queue_test.rs"]
mod tests;

#[cfg(test)]
#[path = "deadline_queue_mbt_test.rs"]
mod deadline_queue_mbt_test;

/// Names one reservation: its time, and its place among those of the same
/// instant, which keep their order.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DeadlineKey {
  at: Instant,
  order: u64,
}

/// What the timer thread does next.
pub(crate) enum Turn<D> {
  /// Runs a decision whose time has come.
  Run(D),
  /// Sleeps for that long, or until a push wakes it when nothing waits.
  Sleep(Option<Duration>),
}

/// Until when the timer thread sleeps, as its last look at the queue left it.
enum Sleep {
  /// It is about to look at the queue: it runs, or a push has woken it.
  Awake,
  Until(Instant),
  /// Nothing waited.
  Forever,
}

/// The decisions that wait for their time, and until when the timer thread
/// sleeps. Both are under the timer's one lock, so no push falls between the
/// thread's last look and its sleep.
///
/// Pekko keeps a cancelled task in its wheel until the tick of its time
/// (`LightArrayRevolverScheduler.scala` L346-364), and wakes its thread every
/// tick. This queue drops a cancelled decision at once, and wakes the thread
/// only for a decision that comes before the one it sleeps for. A cancel wakes
/// nobody: the thread wakes at the time it slept for, at most once for all the
/// decisions cancelled meanwhile.
///
/// Mirrors `crates/actor/adaptor-std/specs/std_deadline_queue.qnt`.
pub(crate) struct DeadlineQueue<D> {
  waiting: BTreeMap<DeadlineKey, D>,
  next: u64,
  sleep: Sleep,
}

impl<D> DeadlineQueue<D> {
  /// An empty queue whose timer thread is about to look at it.
  pub(crate) const fn new() -> Self {
    Self { waiting: BTreeMap::new(), next: 0, sleep: Sleep::Awake }
  }

  /// Reserves `decide` for `at`. Returns its key, and whether the caller must
  /// wake the timer thread.
  pub(crate) fn push(&mut self, at: Instant, decide: D) -> (DeadlineKey, bool) {
    let key = DeadlineKey { at, order: self.next };
    self.next += 1;
    self.waiting.insert(key, decide);
    let wakes = match self.sleep {
      | Sleep::Awake => false,
      | Sleep::Until(until) => at < until,
      | Sleep::Forever => true,
    };
    if wakes {
      self.sleep = Sleep::Awake;
    }
    (key, wakes)
  }

  /// Takes the decision of `key` out, unless it has run or was cancelled.
  pub(crate) fn cancel(&mut self, key: DeadlineKey) -> Option<D> {
    self.waiting.remove(&key)
  }

  /// What the timer thread does at `now`: it runs the earliest decision that
  /// is due, or sleeps until the earliest one that waits.
  pub(crate) fn turn(&mut self, now: Instant) -> Turn<D> {
    let Some(earliest) = self.waiting.first_entry() else {
      self.sleep = Sleep::Forever;
      return Turn::Sleep(None);
    };
    let at = earliest.key().at;
    if at <= now {
      self.sleep = Sleep::Awake;
      return Turn::Run(earliest.remove());
    }
    self.sleep = Sleep::Until(at);
    Turn::Sleep(Some(at - now))
  }
}
