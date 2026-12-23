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

//! The task a system holds on its scheduler to look at the receive timeouts.

use core::{mem, time::Duration};

use crate::kernel::{actor::scheduler::Cancellable, sync::Arc};

#[cfg(test)]
#[path = "receive_timeout_booking_test.rs"]
mod tests;

/// The one booked look at the receive timeouts of a system: when it comes, and
/// the task that makes it.
///
/// A look that is booked again gets a new token, so that the task it replaces
/// changes nothing when it still comes, and so that the thread that books a
/// look later than another one did cannot keep its own task in place of it.
#[derive(Default)]
pub(in super::super) struct ReceiveTimeoutBooking {
  token: u64,
  at: Option<Duration>,
  task: Option<Arc<dyn Cancellable>>,
}

impl ReceiveTimeoutBooking {
  /// Returns whether the booked look comes by `deadline`.
  pub(super) fn covers(&self, deadline: Duration) -> bool {
    self.at.is_some_and(|at| at <= deadline)
  }

  /// Notes that a look is booked at `at` in place of the present one, and
  /// returns its token and the task to cancel.
  pub(super) fn book(&mut self, at: Duration) -> (u64, Option<Arc<dyn Cancellable>>) {
    self.token += 1;
    self.at = Some(at);
    (self.token, self.task.take())
  }

  /// Keeps the task made for the look of `token`, or returns it when that look
  /// has come or was replaced meanwhile.
  pub(super) fn keep(&mut self, token: u64, task: Arc<dyn Cancellable>) -> Option<Arc<dyn Cancellable>> {
    if self.is_booked(token) {
      self.task = Some(task);
      None
    } else {
      Some(task)
    }
  }

  /// Ends the look of `token` that has come. Returns `None` when another look
  /// replaced it, and otherwise its task to drop.
  pub(super) fn come(&mut self, token: u64) -> Option<Option<Arc<dyn Cancellable>>> {
    if !self.is_booked(token) {
      return None;
    }
    self.at = None;
    Some(mem::take(&mut self.task))
  }

  /// Moves the booked look with a replaced clock. The scheduler keeps the delay
  /// its task has left.
  pub(super) fn move_clock(&mut self, previous_now: Duration, installed_now: Duration) {
    self.at = self.at.map(|at| installed_now.saturating_add(at.saturating_sub(previous_now)));
  }

  fn is_booked(&self, token: u64) -> bool {
    self.token == token && self.at.is_some()
  }
}
