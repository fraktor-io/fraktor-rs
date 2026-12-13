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

//! The receive timeout state of one actor.

use core::time::Duration;

use crate::receive_timeout::{ReceiveTimeoutSetting, ReceiveTimeoutTask};

#[cfg(test)]
#[path = "receive_timeout_state_test.rs"]
mod tests;

/// The receive timeout state of one actor: the setting it asked for last,
/// the one scheduled firing, and the version that tells a change apart
/// across one message handling.
///
/// Mirrors `dungeon.ReceiveTimeout.State(timeout, task, version)` of
/// Pekko. The version is compared only across one handling, as in the
/// original; it never suppresses a `ReceiveTimeout` that already reached
/// the mailbox, which is always delivered.
#[derive(Clone, Copy)]
pub struct ReceiveTimeoutState {
  timeout: ReceiveTimeoutSetting,
  task: ReceiveTimeoutTask,
  version: u32,
}

impl ReceiveTimeoutState {
  /// Creates the state of an actor that sets its timeout for the first
  /// time, at version 1, as `setReceiveTimeout` does in the original.
  pub fn new(timeout: ReceiveTimeoutSetting) -> Self {
    Self { timeout, task: ReceiveTimeoutTask::Empty, version: 1 }
  }

  /// The setting the actor asked for last.
  pub fn setting(&self) -> ReceiveTimeoutSetting {
    self.timeout
  }

  /// The version of the state, for the comparison across one handling.
  pub fn version(&self) -> u32 {
    self.version
  }

  /// The current task state of the receive timeout.
  pub fn task(&self) -> ReceiveTimeoutTask {
    self.task
  }

  /// The scheduled firing, when one is still to run.
  pub fn scheduled(&self) -> Option<(Duration, Duration)> {
    match self.task {
      | ReceiveTimeoutTask::Scheduled { deadline, timeout } => Some((deadline, timeout)),
      | _ => None,
    }
  }

  /// Records a new setting, as `setReceiveTimeout` does: the setting is
  /// replaced and the version advances; nothing is rescheduled here.
  pub fn set_receive_timeout(&mut self, timeout: ReceiveTimeoutSetting) {
    self.timeout = timeout;
    self.version = self.version.wrapping_add(1);
  }

  /// Cancels the scheduled firing, as `cancelReceiveTimeoutTask` does.
  pub fn cancel_task(&mut self) {
    if self.task != ReceiveTimeoutTask::Empty {
      self.task = ReceiveTimeoutTask::Empty;
      self.version = self.version.wrapping_add(1);
    }
  }

  /// Clears the scheduled firing without advancing the version, as
  /// `rescheduleReceiveTimeout` cancels `data.task` before it arms the
  /// next one, and only the arm that succeeds advances `version`.
  pub fn clear_scheduled(&mut self) {
    if let ReceiveTimeoutTask::Scheduled { .. } = self.task {
      self.task = ReceiveTimeoutTask::Empty;
    }
  }

  /// Returns whether a check asked to reschedule `reschedule` arms a
  /// new firing: a finite setting reschedules when asked to, or when
  /// nothing is scheduled.
  pub fn needs_schedule(&self, reschedule: bool) -> bool {
    matches!(self.timeout, ReceiveTimeoutSetting::Finite(_)) && (reschedule || self.task == ReceiveTimeoutTask::Empty)
  }

  /// Runs `checkReceiveTimeout`: with a finite setting, reschedule when
  /// asked to or when nothing is scheduled using the wheel-aligned `deadline`;
  /// with any other setting, cancel what is scheduled. A `None` deadline
  /// (past the clock's range) schedules nothing.
  pub fn check(&mut self, reschedule: bool, deadline: Option<Duration>) {
    match self.timeout {
      | ReceiveTimeoutSetting::Finite(timeout) => {
        if reschedule || self.task == ReceiveTimeoutTask::Empty {
          self.task = match deadline {
            | Some(deadline) => ReceiveTimeoutTask::Scheduled { deadline, timeout },
            | None => ReceiveTimeoutTask::Empty,
          };
          self.version = self.version.wrapping_add(1);
        }
      },
      | _ => self.cancel_task(),
    }
  }

  /// Runs `checkReceiveTimeout` for a zero timeout and returns
  /// whether the caller must send the timeout at once. The original's
  /// scheduler sends a zero delay on the spot and returns a task that
  /// cannot be cancelled, so the state records the firing as already
  /// in the mailbox: nothing is scheduled, no deadline is indexed,
  /// and a later cancel only clears this record without taking the
  /// message back.
  pub fn check_zero_timeout(&mut self, reschedule: bool) -> bool {
    if reschedule || self.task == ReceiveTimeoutTask::Empty {
      self.task = ReceiveTimeoutTask::Fired;
      self.version = self.version.wrapping_add(1);
      true
    } else {
      false
    }
  }

  /// Moves the scheduled firing to a new deadline, keeping its
  /// timeout. Used when the clock the deadline was measured on is
  /// replaced, so the firing keeps the remaining time it had.
  pub fn move_deadline(&mut self, deadline: Duration) {
    if let ReceiveTimeoutTask::Scheduled { deadline: at, .. } = &mut self.task {
      *at = deadline;
    }
  }

  /// Marks the scheduled firing as fired: the deadline is gone and its
  /// message is in the mailbox, so one firing puts exactly one message.
  pub fn mark_fired(&mut self) {
    self.task = ReceiveTimeoutTask::Fired;
  }
}
