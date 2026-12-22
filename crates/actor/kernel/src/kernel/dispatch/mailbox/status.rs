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

//! The status word of a mailbox.

use fraktor_actor_kernel_domain::dispatch::mailbox::MailboxStatusWord;
use portable_atomic::{AtomicU32, Ordering};

#[cfg(test)]
#[path = "status_test.rs"]
mod tests;

/// The status of a mailbox in one atomic word.
///
/// Mirrors the `status` of `org.apache.pekko.dispatch.Mailbox`
/// (`Mailbox.scala:47-55`, `:160-230`): bit 0 is closed and bit 1 is scheduled.
/// Bit 2 is the "has system messages" flag, which Pekko does not have, and the
/// suspend count lives from bit 3 up.
/// Closed never clears; once it is set, the other bits mean nothing.
///
/// The operations are the status part of `specs/mailbox_scheduling.qnt`.
/// Scheduling takes two steps there and here: the caller reads
/// [`can_be_scheduled`](Self::can_be_scheduled), then calls
/// [`set_as_scheduled`](Self::set_as_scheduled), one `fetch_or` that looks at
/// the closed and scheduled bits only, as Pekko's `setAsScheduled` looks only
/// at `shouldScheduleMask`.
pub(crate) struct MailboxStatus(AtomicU32);

impl MailboxStatus {
  pub(crate) const fn new() -> Self {
    Self(AtomicU32::new(MailboxStatusWord::new().raw()))
  }

  fn load(&self) -> MailboxStatusWord {
    MailboxStatusWord::from_raw(self.0.load(Ordering::Acquire))
  }

  /// Returns the status word (Pekko's `currentStatus`).
  pub(crate) fn current(&self) -> u32 {
    self.load().raw()
  }

  pub(crate) fn is_closed(&self) -> bool {
    self.load().is_closed()
  }

  /// Returns whether the mailbox is closed, in the one order of all `SeqCst`
  /// accesses. The thread that has just left a run in the mailbox asks this:
  /// when it reads an open mailbox, the close finds the run.
  pub(crate) fn is_closed_seq_cst(&self) -> bool {
    MailboxStatusWord::from_raw(self.0.load(Ordering::SeqCst)).is_closed()
  }

  /// Returns whether the scheduled bit is set (Pekko's `isScheduled`).
  pub(crate) fn is_scheduled(&self) -> bool {
    self.load().is_scheduled()
  }

  /// Returns whether the status word `status` has the scheduled bit set
  /// (Pekko's `Mailbox.isScheduled`, `(currentStatus & Scheduled) != 0`).
  pub(crate) const fn is_scheduled_in(status: u32) -> bool {
    MailboxStatusWord::from_raw(status).is_scheduled()
  }

  /// Returns whether the "has system messages" flag is up.
  pub(crate) fn has_system_messages(&self) -> bool {
    self.load().has_system_messages()
  }

  /// Returns whether the suspend count is above zero (Pekko's
  /// `isSuspended`).
  pub(crate) fn is_suspended(&self) -> bool {
    self.load().is_suspended()
  }

  /// Returns the number of suspends that still wait for an answer.
  pub(crate) fn suspend_count(&self) -> usize {
    self.load().suspend_count() as usize
  }

  /// Returns whether a run may take a normal message: open and not suspended
  /// (Pekko's `shouldProcessMessage`).
  pub(crate) fn should_process_message(&self) -> bool {
    self.load().should_process_message()
  }

  /// Returns whether a run would have work, given what the queues hold
  /// (Pekko's `canBeScheduledForExecution` without the hints): an open
  /// mailbox runs for any message, a suspended one for a system message only,
  /// a closed one never. The status is read once, and each queue is asked
  /// only when the answer depends on it.
  pub(crate) fn can_be_scheduled(
    &self,
    has_messages: impl FnOnce() -> bool,
    has_system_messages: impl FnOnce() -> bool,
  ) -> bool {
    let status = self.load();
    if status.is_closed() {
      false
    } else if status.is_suspended() {
      has_system_messages()
    } else {
      has_messages() || has_system_messages()
    }
  }

  /// Sets the scheduled bit with one `fetch_or`, and returns whether this
  /// call turned it on in an open mailbox. Only that caller submits the
  /// mailbox to the pool.
  pub(crate) fn set_as_scheduled(&self) -> bool {
    MailboxStatusWord::from_raw(self.0.fetch_or(MailboxStatusWord::SCHEDULED, Ordering::AcqRel)).set_as_scheduled_won()
  }

  /// Clears the scheduled bit at the end of a run (Pekko's `setAsIdle`).
  pub(crate) fn set_as_idle(&self) {
    self.0.fetch_and(!MailboxStatusWord::SCHEDULED, Ordering::AcqRel);
  }

  /// Raises the "has system messages" flag. A sender of a system message
  /// raises it after the enqueue, inside the gate's lock.
  pub(crate) fn raise_system_flag(&self) {
    self.0.fetch_or(MailboxStatusWord::HAS_SYSTEM_MESSAGES, Ordering::AcqRel);
  }

  /// Lowers the flag. A run lowers it before
  /// it empties the system queue; the other order would leave a message that
  /// arrives in between in the queue with the flag down.
  pub(crate) fn clear_system_flag(&self) {
    self.0.fetch_and(!MailboxStatusWord::HAS_SYSTEM_MESSAGES, Ordering::AcqRel);
  }

  /// Adds one to the suspend count and returns whether the mailbox was not
  /// suspended before. A closed mailbox stays as it is and returns `false`.
  /// When the 29-bit suspend count is already at its maximum, it saturates
  /// without disturbing the flag bits and returns `false`.
  pub(crate) fn suspend(&self) -> bool {
    let mut status = self.load();
    loop {
      let Some((next, newly_suspended)) = status.suspend_step() else {
        return false;
      };
      match self.0.compare_exchange_weak(status.raw(), next.raw(), Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => return newly_suspended,
        | Err(actual) => status = MailboxStatusWord::from_raw(actual),
      }
    }
  }

  /// Takes one from the suspend count, stopping at zero, and returns whether
  /// the mailbox is no longer suspended. A closed mailbox stays as it is and
  /// returns `false`.
  pub(crate) fn resume(&self) -> bool {
    let mut status = self.load();
    loop {
      let Some((next, no_longer_suspended)) = status.resume_step() else {
        return false;
      };
      match self.0.compare_exchange_weak(status.raw(), next.raw(), Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => return no_longer_suspended,
        | Err(actual) => status = MailboxStatusWord::from_raw(actual),
      }
    }
  }

  /// Sets the closed bit and returns whether this call closed the mailbox. It
  /// is `SeqCst` for [`is_closed_seq_cst`](Self::is_closed_seq_cst).
  pub(crate) fn become_closed(&self) -> bool {
    MailboxStatusWord::from_raw(self.0.fetch_or(MailboxStatusWord::CLOSED, Ordering::SeqCst)).become_closed_won()
  }
}
