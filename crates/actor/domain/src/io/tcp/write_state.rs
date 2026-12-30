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

//! The one write that a connection has, and who may write next.

use super::{ResumeVerdict, WriteProgress, WriteProgressError, WriteVerdict};

#[cfg(test)]
#[path = "write_state_test.rs"]
mod tests;

/// The one write that a connection has, and who may write next.
///
/// Mirrors `pendingWrite`, `writingSuspended` and `interestedInResume` of `TcpConnection`. A write has one or
/// more elements, of which one with bytes is here at a time. The kernel has the bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriteState {
  left: u64,
  is_suspended: bool,
  has_waiter: bool,
}

impl WriteState {
  /// Nothing was written yet.
  pub const NEW: Self = Self { left: 0, is_suspended: false, has_waiter: false };

  /// Decides about a write. A refusal because of an earlier write suspends the writing with
  /// `use_resume_writing`, until somebody [resumes](Self::resume) it.
  pub const fn offer(&mut self, use_resume_writing: bool) -> WriteVerdict {
    if self.is_suspended {
      WriteVerdict::RefuseSuspended
    } else if self.is_pending() {
      if use_resume_writing {
        self.is_suspended = true;
      }
      WriteVerdict::RefuseFull
    } else {
      WriteVerdict::Accept
    }
  }

  /// Goes on to an element of `length` bytes. Fails when the one before is not finished.
  ///
  /// # Errors
  ///
  /// Returns [`WriteProgressError`] then, and changes nothing.
  pub const fn begin(&mut self, length: u64) -> Result<(), WriteProgressError> {
    if self.is_pending() {
      return Err(WriteProgressError);
    }
    self.left = length;
    Ok(())
  }

  /// Counts `taken` bytes of the element, which the host has now.
  ///
  /// # Errors
  ///
  /// Returns [`WriteProgressError`] when these are more than are left, and changes nothing.
  pub const fn advance(&mut self, taken: u64) -> Result<WriteProgress, WriteProgressError> {
    if taken > self.left {
      return Err(WriteProgressError);
    }
    self.left -= taken;
    if self.left == 0 {
      Ok(WriteProgress::Finished)
    } else {
      Ok(WriteProgress::Unfinished)
    }
  }

  /// Ends the suspension, and decides what the requester hears.
  pub const fn resume(&mut self) -> ResumeVerdict {
    self.is_suspended = false;
    if !self.is_pending() {
      ResumeVerdict::Resumed
    } else if self.has_waiter {
      ResumeVerdict::Refuse
    } else {
      self.has_waiter = true;
      ResumeVerdict::Later
    }
  }

  /// Whether the one who waits to write again hears of it now. That is once, when no bytes are left.
  pub const fn wake_waiter(&mut self) -> bool {
    if self.has_waiter && !self.is_pending() {
      self.has_waiter = false;
      true
    } else {
      false
    }
  }

  /// Whether the host has not taken all bytes.
  #[must_use]
  pub const fn is_pending(&self) -> bool {
    self.left > 0
  }
}
