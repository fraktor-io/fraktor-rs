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

//! Tracks active mailbox run reservations and publishes terminal completion
//! once the last reservation drops.

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::actor_system::termination::{TerminationFuture, TerminationOutcome};
use crate::kernel::sync::{LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "reservation_tracker_test.rs"]
mod tests;

const FATAL_ARMED: usize = 1 << (usize::BITS - 1);
const COUNT_MASK: usize = !FATAL_ARMED;

/// Tracks live [`MailboxRun`](super::MailboxRun) instances across a system
/// without adding per-reservation strong references or executor strong
/// references.
///
/// The low bits of `state` count active reservations; the high bit
/// (`FATAL_ARMED`) is set irreversibly once terminal teardown has closed all
/// paths and is ready to publish [`TerminationFuture`]. Publication runs at
/// most once, strictly outside every lock, after the active count reaches zero.
pub(crate) struct ReservationTracker {
  state: AtomicUsize,
  pending: LockCell<Option<(TerminationFuture, TerminationOutcome)>>,
}

impl ReservationTracker {
  pub(crate) fn new() -> Self {
    Self {
      state: AtomicUsize::new(0),
      pending: LockCell::new(SpinLockFactory.new_lock(), "ReservationTracker::pending", None),
    }
  }

  /// Acquires one reservation slot while terminal publication has not been
  /// armed. Returns `false` once [`arm_completion`](Self::arm_completion) has
  /// armed teardown.
  pub(crate) fn try_acquire(&self) -> bool {
    let mut current = self.state.load(Ordering::Acquire);
    loop {
      if current & FATAL_ARMED != 0 {
        return false;
      }
      assert!(current & COUNT_MASK < COUNT_MASK, "mailbox reservation count overflowed");
      match self.state.compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => return true,
        | Err(actual) => current = actual,
      }
    }
  }

  /// Releases one reservation slot. When this drops the last active
  /// reservation after teardown was armed, publishes completion outside every
  /// lock.
  pub(crate) fn release(&self) {
    let prev = self.state.fetch_sub(1, Ordering::AcqRel);
    debug_assert!(prev & COUNT_MASK > 0, "mailbox reservation count underflowed");
    if prev == (FATAL_ARMED | 1) {
      self.publish_pending();
    }
  }

  /// Arms terminal completion publication. Publishes immediately (outside
  /// locks) when no reservation is active; otherwise defers publication until
  /// the last active reservation calls [`release`](Self::release).
  pub(crate) fn arm_completion(&self, termination: TerminationFuture, outcome: TerminationOutcome) {
    let unused = self.pending.with(|slot| match slot {
      | None => {
        *slot = Some((termination, outcome));
        None
      },
      | Some(_) => Some((termination, outcome)),
    });
    drop(unused);
    let prev = self.state.fetch_or(FATAL_ARMED, Ordering::AcqRel);
    if prev & COUNT_MASK == 0 {
      self.publish_pending();
    }
  }

  fn publish_pending(&self) {
    let pending = self.pending.with(Option::take);
    if let Some((termination, outcome)) = pending {
      let wakers = termination.complete(outcome);
      for waker in wakers {
        waker.wake();
      }
    }
  }
}
