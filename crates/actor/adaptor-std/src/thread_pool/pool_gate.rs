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

//! What a [`ForkJoinExecutor`](super::ForkJoinExecutor) shows to those who do
//! not hold its lock.

use std::sync::atomic::{AtomicU64, Ordering};

use super::fork_join_decision::{spawns_worker, wakes_peer};

#[cfg(test)]
#[path = "pool_gate_test.rs"]
mod tests;

const COUNT_BITS: u32 = 15;
const COUNT_MAX: usize = (1 << COUNT_BITS) - 1;
const LOOKING: u64 = 1 << 60;
const CLOSED: u64 = 1 << 61;
const SURPLUS: u64 = 1 << 62;
const FULL: u64 = 1 << 63;

/// The counts and flags of the pool as of one moment.
///
/// A count that does not fit is shown as the largest one that does. That can
/// only make [`calls_for_worker`](Self::calls_for_worker) say yes too often,
/// and the pool's lock then gives the exact answer.
#[derive(Clone, Copy)]
pub(super) struct PoolView(u64);

/// The workers a submission can count on or call for.
pub(super) struct WorkerCounts {
  pub(super) asleep: usize,
  pub(super) signalled: usize,
  pub(super) starting: usize,
  pub(super) unspawned: usize,
}

/// The [`PoolView`] of a pool in one word, written only under the pool's lock.
#[repr(align(128))]
pub(super) struct PoolGate(AtomicU64);

impl PoolView {
  pub(super) fn new(counts: &WorkerCounts) -> Self {
    let fields = [counts.asleep, counts.signalled, counts.starting, counts.unspawned];
    Self(fields.iter().rev().fold(0, |word, count| (word << COUNT_BITS) | (*count).min(COUNT_MAX) as u64))
  }

  /// A worker holds the pool's lock and goes through the queues.
  #[must_use]
  pub(super) const fn looking(self) -> Self {
    Self(self.0 | LOOKING)
  }

  #[must_use]
  pub(super) const fn closed(self, closed: bool) -> Self {
    if closed {
      Self(self.0 | CLOSED)
    } else {
      self
    }
  }

  #[must_use]
  pub(super) const fn surplus(self, surplus: bool) -> Self {
    if surplus {
      Self(self.0 | SURPLUS)
    } else {
      self
    }
  }

  #[must_use]
  pub(super) const fn full(self, full: bool) -> Self {
    if full {
      Self(self.0 | FULL)
    } else {
      self
    }
  }

  pub(super) const fn is_looking(self) -> bool {
    self.0 & LOOKING != 0
  }

  pub(super) const fn is_closed(self) -> bool {
    self.0 & CLOSED != 0
  }

  pub(super) const fn is_surplus(self) -> bool {
    self.0 & SURPLUS != 0
  }

  pub(super) const fn is_full(self) -> bool {
    self.0 & FULL != 0
  }

  pub(super) const fn counts(self) -> WorkerCounts {
    WorkerCounts { asleep: self.count(0), signalled: self.count(1), starting: self.count(2), unspawned: self.count(3) }
  }

  const fn count(self, place: u32) -> usize {
    (self.0 >> (place * COUNT_BITS)) as usize & COUNT_MAX
  }

  /// Whether a submission that leaves `waiting` tasks in its queue has to go
  /// to the pool's lock: a worker may be about to sleep, or one more can be
  /// woken or started for these tasks.
  pub(super) const fn calls_for_worker(self, waiting: usize) -> bool {
    let WorkerCounts { asleep, signalled, starting, unspawned } = self.counts();
    self.is_looking()
      || wakes_peer(waiting, asleep, signalled)
      || spawns_worker(waiting, asleep, signalled, starting, unspawned)
  }
}

impl PoolGate {
  pub(super) const fn new(view: PoolView) -> Self {
    Self(AtomicU64::new(view.0))
  }

  /// Shows `view`. The caller holds the pool's lock.
  pub(super) fn publish(&self, view: PoolView) {
    self.0.store(view.0, Ordering::Relaxed);
  }

  /// Adds to what is shown that a worker goes through the queues. The caller
  /// holds the pool's lock. The rest stays as it was before the caller took it:
  /// a worker that has just woken may find no task, so it is not active yet.
  pub(super) fn note_look(&self) {
    self.publish(self.view().looking());
  }

  pub(super) fn view(&self) -> PoolView {
    PoolView(self.0.load(Ordering::Relaxed))
  }
}
