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

//! Lock-free startup cutover state for a router head mailbox.

use core::hint;

use portable_atomic::{AtomicU64, Ordering};

#[cfg(test)]
#[path = "routing_startup_test.rs"]
mod tests;

/// Bit 0: direct routing is open (monotonic once set).
const OPEN: u64 = 1;
/// Bits 1..16: number of senders currently enqueueing into a buffering head.
const IN_FLIGHT_SHIFT: u32 = 1;
const IN_FLIGHT_UNIT: u64 = 1 << IN_FLIGHT_SHIFT;
const MAX_IN_FLIGHT: u64 = 0x7FFF;
const IN_FLIGHT_MASK: u64 = MAX_IN_FLIGHT << IN_FLIGHT_SHIFT;
/// Bits 16..64: monotonic counter of startup enqueues while buffering.
const ENQUEUES_SHIFT: u32 = 16;
const ENQUEUES_UNIT: u64 = 1 << ENQUEUES_SHIFT;

const fn is_open_word(word: u64) -> bool {
  (word & OPEN) != 0
}

const fn in_flight_of(word: u64) -> u64 {
  (word & IN_FLIGHT_MASK) >> IN_FLIGHT_SHIFT
}

const fn enqueues_of(word: u64) -> u64 {
  word >> ENQUEUES_SHIFT
}

const fn pack(open: bool, in_flight: u64, enqueues: u64) -> u64 {
  (open as u64) | ((in_flight & MAX_IN_FLIGHT) << IN_FLIGHT_SHIFT) | (enqueues << ENQUEUES_SHIFT)
}

/// Lock-free state coordinating normal sends and the transition from startup
/// buffering to direct routing on a router head mailbox.
///
/// Non-router mailboxes start in the open state, where every query is a single
/// atomic load. A router head begins buffering before any sender reaches it;
/// senders bracket their queue calls with [`while_buffering`](Self::while_buffering)
/// without holding any lock around the queue, and cutover succeeds via
/// [`try_open_at`](Self::try_open_at) only when no sender is in flight and no
/// enqueue has occurred since the empty-queue snapshot.
pub(crate) struct RoutingStartup(AtomicU64);

impl RoutingStartup {
  /// Creates an already-open state (default for non-router mailboxes).
  pub(crate) const fn open() -> Self {
    Self(AtomicU64::new(OPEN))
  }

  /// Switches a router head into startup buffering before senders reach it.
  pub(crate) fn begin_buffering(&self) {
    self.0.store(0, Ordering::Release);
  }

  /// Returns whether direct routing is already open.
  pub(crate) fn is_open(&self) -> bool {
    is_open_word(self.0.load(Ordering::Acquire))
  }

  /// Records one enqueue while buffering so an earlier empty-queue snapshot
  /// cannot open direct routing.
  pub(crate) fn note_enqueue(&self) {
    if self.is_open() {
      return;
    }
    self.0.fetch_add(ENQUEUES_UNIT, Ordering::AcqRel);
  }

  /// Runs `work` on `value` while registered as an in-flight buffering sender,
  /// returning `Err(value)` if direct routing has already opened.
  ///
  /// No lock is held during `work`; if `work` unwinds, the in-flight count is
  /// still decremented while the enqueue counter stays incremented.
  pub(crate) fn try_while_buffering<T, R>(&self, value: T, work: impl FnOnce(T) -> R) -> Result<R, T> {
    struct LeaveOnDrop<'a>(&'a AtomicU64);
    impl Drop for LeaveOnDrop<'_> {
      fn drop(&mut self) {
        self.0.fetch_sub(IN_FLIGHT_UNIT, Ordering::Release);
      }
    }
    loop {
      let word = self.0.load(Ordering::Acquire);
      if is_open_word(word) {
        return Err(value);
      }
      let in_flight = in_flight_of(word);
      if in_flight == MAX_IN_FLIGHT {
        hint::spin_loop();
        continue;
      }
      let next = pack(false, in_flight + 1, enqueues_of(word).wrapping_add(1));
      if self.0.compare_exchange_weak(word, next, Ordering::AcqRel, Ordering::Acquire).is_ok() {
        let _leave = LeaveOnDrop(&self.0);
        return Ok(work(value));
      }
    }
  }

  /// Opens direct routing, whatever the head has got for itself meanwhile.
  pub(crate) fn open_now(&self) {
    self.0.fetch_or(OPEN, Ordering::AcqRel);
  }

  /// Returns the current startup enqueue count if the head is still buffering
  /// and no sender is in flight, or `None` otherwise.
  pub(crate) fn snapshot_if_idle(&self) -> Option<u64> {
    let word = self.0.load(Ordering::Acquire);
    (!is_open_word(word) && in_flight_of(word) == 0).then(|| enqueues_of(word))
  }

  /// Opens direct routing atomically if the head is still buffering, no sender
  /// is in flight, and no enqueue occurred since `enqueues` was snapshotted.
  pub(crate) fn try_open_at(&self, enqueues: u64) -> bool {
    let expected = pack(false, 0, enqueues);
    let target = pack(true, 0, enqueues);
    self.0.compare_exchange(expected, target, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }
}
