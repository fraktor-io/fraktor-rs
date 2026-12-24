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

//! Counts the live work of a system, publishes its completion once the last of
//! it is gone, and wakes the callers that wait for the end.

use alloc::vec::Vec;
use core::mem;

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::Terminated;
use crate::kernel::executor::SettleAttention;
use crate::kernel::sync::{Arc, LockCell};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::WakeSignal;

#[cfg(test)]
#[path = "reservation_tracker_test.rs"]
mod tests;

const FATAL_ARMED: usize = 1 << (usize::BITS - 1);
const COUNT_MASK: usize = !FATAL_ARMED;

/// Counts the live work of a system without adding per-reservation strong
/// references or executor strong references.
///
/// One reservation is one piece of work that is not done yet, wherever it is:
/// each [`MailboxRun`](super::MailboxRun) from just before its scheduled bit
/// is up until it is dropped, and each other task of the system's list from its
/// place in the list until its frame is left
/// ([`WorkShare`](crate::kernel::dispatch::calling_thread::WorkShare)). So one
/// read of [`live`](Self::live) tells whether anything is left to run. Pekko
/// counts no runs: its threads and the garbage collector keep a run that is
/// still going (`Dispatcher.scala:146-171`). Here the end of the system has to
/// know.
///
/// The low bits of `state` count active reservations; the high bit
/// (`FATAL_ARMED`) is set irreversibly once terminal teardown has closed all
/// paths and is ready to publish [`TerminationFuture`]. Publication runs at
/// most once, strictly outside every lock, after the active count reaches zero.
///
/// A caller that waits for the end sleeps here as well. It registers its
/// signal ([`register`](Self::register)) before it looks whether it has to
/// wait, and whoever makes a change it may wait for calls
/// [`wake`](Self::wake) after the change. So either the look finds the change
/// or the change finds the sleeper ([`SettleAttention`] tells by which memory
/// order). A change here is a `SeqCst` access of the count.
pub(crate) struct ReservationTracker {
  state: AtomicUsize,
  attention: Arc<SettleAttention>,
  end: LockCell<PendingEnd>,
}

/// What the end of the system still owes to those who wait for it.
struct PendingEnd {
  completion: Option<(TerminationFuture, Terminated)>,
  /// The signals of the callers that wait.
  sleepers: Vec<Arc<dyn WakeSignal>>,
}

impl ReservationTracker {
  /// Counts the work of the system whose settles read `attention`.
  pub(crate) fn new(locks: &dyn LockFactory, attention: Arc<SettleAttention>) -> Self {
    let end = PendingEnd { completion: None, sleepers: Vec::new() };
    Self { state: AtomicUsize::new(0), attention, end: LockCell::new(locks.new_lock(), "ReservationTracker::end", end) }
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

  /// Releases one reservation slot, outside every lock. When this drops the
  /// last active reservation, it publishes a completion that teardown has
  /// armed, and wakes the callers that wait for the end.
  ///
  /// Whoever has done its work releases first and then asks whether an end needs
  /// a settle (`SettleAttention::needs_settle`). Whoever asks for the end raises
  /// it first and then reads [`live`](Self::live). All four accesses are
  /// `SeqCst`, so one of the two sees the other and moves the end on.
  pub(crate) fn release(&self) {
    let prev = self.state.fetch_sub(1, Ordering::SeqCst);
    debug_assert!(prev & COUNT_MASK > 0, "mailbox reservation count underflowed");
    if prev & COUNT_MASK == 1 {
      if prev & FATAL_ARMED != 0 {
        self.publish_pending();
      }
      self.wake();
    }
  }

  /// Returns how many pieces of work are live. A context that ends a call
  /// wakes nobody while it finds some, because the last one of them does. The
  /// read is `SeqCst`, so that the caller this wakes finds what the call has
  /// changed.
  pub(crate) fn live(&self) -> usize {
    self.state.load(Ordering::SeqCst) & COUNT_MASK
  }

  /// Returns whether the end of the system has begun and no work is live, for
  /// a context that has given the place of its work back without doing it. A
  /// drive of the end that found this place has left the end to that context.
  ///
  /// This reads the attention after the place is given back, as every context
  /// does that has done its work ([`release`](Self::release)).
  pub(crate) fn end_is_left_alone(&self) -> bool {
    self.live() == 0 && self.attention.is_end_raised()
  }

  /// Returns whether the system has closed and no work is live, so that
  /// nothing more comes of it.
  pub(crate) fn is_closed(&self) -> bool {
    self.state.load(Ordering::SeqCst) == FATAL_ARMED
  }

  /// Arms terminal completion publication, and turns every later reservation
  /// away. Publishes immediately (outside locks) when no reservation is active;
  /// otherwise defers publication until the last active reservation calls
  /// [`release`](Self::release). A system whose `/` has failed closes without a
  /// `completion`, because its termination never completes.
  pub(crate) fn arm_completion(&self, completion: Option<(TerminationFuture, Terminated)>) {
    let unused = self.end.with(|end| match (&end.completion, completion) {
      | (None, completion) => {
        end.completion = completion;
        None
      },
      | (Some(_), unused) => unused,
    });
    drop(unused);
    let prev = self.state.fetch_or(FATAL_ARMED, Ordering::SeqCst);
    if prev & COUNT_MASK == 0 {
      self.publish_pending();
      self.wake();
    }
  }

  fn publish_pending(&self) {
    let pending = self.end.with(|end| end.completion.take());
    if let Some((termination, outcome)) = pending {
      let wakers = termination.complete(outcome);
      for waker in wakers {
        waker.wake();
      }
    }
  }

  /// Lets `signal` be raised by the next change a caller that waits for the
  /// end may wait for. The caller registers first and then looks whether it
  /// has to wait. A signal that is registered already stays so.
  pub(crate) fn register(&self, signal: &Arc<dyn WakeSignal>) {
    self.end.with(|end| {
      if !end.sleepers.iter().any(|sleeper| Arc::ptr_eq(sleeper, signal)) {
        end.sleepers.push(Arc::clone(signal));
      }
      self.attention.set_sleepers(true);
    });
  }

  /// Takes `signal` back, for a caller that waits no more.
  pub(crate) fn forget(&self, signal: &Arc<dyn WakeSignal>) {
    let forgotten = self.end.with(|end| {
      let index = end.sleepers.iter().position(|sleeper| Arc::ptr_eq(sleeper, signal))?;
      let forgotten = end.sleepers.swap_remove(index);
      self.attention.set_sleepers(!end.sleepers.is_empty());
      Some(forgotten)
    });
    drop(forgotten);
  }

  /// Wakes the callers that wait for the end, so that they look again. Called
  /// outside every lock, after the change they may wait for. Without a
  /// sleeper it only reads the attention.
  pub(crate) fn wake(&self) {
    if !self.attention.has_sleepers() {
      return;
    }
    let sleepers = self.end.with(|end| {
      self.attention.set_sleepers(false);
      mem::take(&mut end.sleepers)
    });
    for sleeper in sleepers {
      sleeper.notify();
    }
  }
}
