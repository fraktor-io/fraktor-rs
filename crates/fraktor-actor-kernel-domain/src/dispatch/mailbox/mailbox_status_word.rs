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

//! Pure bit-layout queries and transitions for the mailbox status word.

/// The pure bit-encoded status word of a mailbox.
///
/// Mirrors the `status` word of `org.apache.pekko.dispatch.Mailbox`
/// (`Mailbox.scala:47-55`, `:160-230`): bit 0 is closed, bit 1 is scheduled,
/// bit 2 is the "has system messages" flag, and the 29-bit suspend count lives
/// from bit 3 up. The atomic shell in `fraktor-actor-kernel` owns the CAS loops
/// and delegates all bit-level queries and next-word computations here.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct MailboxStatusWord(u32);

impl MailboxStatusWord {
  /// Bit 0: mailbox is closed (monotonic; once set it never clears).
  pub const CLOSED: u32 = 1;
  /// Bit 1: mailbox is scheduled for execution.
  pub const SCHEDULED: u32 = 2;
  /// Bit 2: mailbox has queued system messages.
  pub const HAS_SYSTEM_MESSAGES: u32 = 4;
  /// Bit 3+: unit increment for the 29-bit suspend count.
  pub const SUSPEND_UNIT: u32 = 8;
  /// Mask of bits that prevent normal message processing (closed or suspended).
  pub const SHOULD_NOT_PROCESS: u32 = !(Self::SCHEDULED | Self::HAS_SYSTEM_MESSAGES);

  /// Creates an open, idle, unsuspended status word with no system messages.
  #[must_use]
  pub const fn new() -> Self {
    Self(0)
  }

  /// Wraps a raw status word read from an atomic cell.
  #[must_use]
  pub const fn from_raw(word: u32) -> Self {
    Self(word)
  }

  /// Returns the underlying raw `u32` status word.
  #[must_use]
  pub const fn raw(self) -> u32 {
    self.0
  }

  /// Returns whether the closed bit is set.
  #[must_use]
  pub const fn is_closed(self) -> bool {
    (self.0 & Self::CLOSED) != 0
  }

  /// Returns whether the scheduled bit is set (`Mailbox.isScheduled`).
  #[must_use]
  pub const fn is_scheduled(self) -> bool {
    (self.0 & Self::SCHEDULED) != 0
  }

  /// Returns whether the "has system messages" flag is set.
  #[must_use]
  pub const fn has_system_messages(self) -> bool {
    (self.0 & Self::HAS_SYSTEM_MESSAGES) != 0
  }

  /// Returns whether the suspend count is above zero (`Mailbox.isSuspended`).
  #[must_use]
  pub const fn is_suspended(self) -> bool {
    self.0 >= Self::SUSPEND_UNIT
  }

  /// Returns the 29-bit suspend count.
  #[must_use]
  pub const fn suspend_count(self) -> u32 {
    self.0 / Self::SUSPEND_UNIT
  }

  /// Returns whether a run may process a normal message: open and not suspended
  /// (`Mailbox.shouldProcessMessage`).
  #[must_use]
  pub const fn should_process_message(self) -> bool {
    (self.0 & Self::SHOULD_NOT_PROCESS) == 0
  }

  /// Returns whether a run would have work given queue availability:
  /// a closed mailbox never runs, a suspended mailbox runs only for system
  /// messages, and an open unsuspended mailbox runs for any message.
  #[must_use]
  pub const fn can_be_scheduled(self, has_messages: bool, has_system_messages: bool) -> bool {
    if self.is_closed() {
      false
    } else if self.is_suspended() {
      has_system_messages
    } else {
      has_messages || has_system_messages
    }
  }

  /// Returns whether a `fetch_or(SCHEDULED)` that observed `self` as the
  /// previous word won the scheduling reservation in an open mailbox.
  #[must_use]
  pub const fn set_as_scheduled_won(self) -> bool {
    (self.0 & (Self::CLOSED | Self::SCHEDULED)) == 0
  }

  /// Returns the word with the scheduled bit set.
  #[must_use]
  pub const fn with_scheduled(self) -> Self {
    Self(self.0 | Self::SCHEDULED)
  }

  /// Returns the word with the scheduled bit cleared (`Mailbox.setAsIdle`).
  #[must_use]
  pub const fn without_scheduled(self) -> Self {
    Self(self.0 & !Self::SCHEDULED)
  }

  /// Returns the word with the "has system messages" flag raised.
  #[must_use]
  pub const fn with_system_flag(self) -> Self {
    Self(self.0 | Self::HAS_SYSTEM_MESSAGES)
  }

  /// Returns the word with the "has system messages" flag cleared.
  #[must_use]
  pub const fn without_system_flag(self) -> Self {
    Self(self.0 & !Self::HAS_SYSTEM_MESSAGES)
  }

  /// Returns whether a `fetch_or(CLOSED)` that observed `self` as the previous
  /// word transitioned the mailbox from open to closed.
  #[must_use]
  pub const fn become_closed_won(self) -> bool {
    (self.0 & Self::CLOSED) == 0
  }

  /// Returns the word with the closed bit set.
  #[must_use]
  pub const fn with_closed(self) -> Self {
    Self(self.0 | Self::CLOSED)
  }

  /// Computes one suspend transition step: returns `None` if closed or if the
  /// 29-bit suspend count is already saturated, otherwise `Some((next, newly_suspended))`.
  #[must_use]
  pub const fn suspend_step(self) -> Option<(Self, bool)> {
    if self.is_closed() {
      return None;
    }
    match self.0.checked_add(Self::SUSPEND_UNIT) {
      | Some(next) => Some((Self(next), !self.is_suspended())),
      | None => None,
    }
  }

  /// Computes one resume transition step: returns `None` if closed, otherwise
  /// `Some((next, no_longer_suspended))` saturating the suspend count at zero.
  #[must_use]
  pub const fn resume_step(self) -> Option<(Self, bool)> {
    if self.is_closed() {
      return None;
    }
    let next = if self.0 < Self::SUSPEND_UNIT { self.0 } else { self.0 - Self::SUSPEND_UNIT };
    Some((Self(next), next < Self::SUSPEND_UNIT))
  }
}

impl Default for MailboxStatusWord {
  fn default() -> Self {
    Self::new()
  }
}
