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

use fraktor_actor_kernel_domain::receive_timeout::{
  ReceiveTimeoutState as DomainReceiveTimeoutState, ReceiveTimeoutTask as DomainReceiveTimeoutTask,
};

use crate::kernel::actor::ReceiveTimeoutSetting;

/// Kernel adapter around the pure domain [`DomainReceiveTimeoutState`].
use core::fmt;
#[derive(Clone, Copy)]
pub(crate) struct ReceiveTimeoutState(DomainReceiveTimeoutState);

impl ReceiveTimeoutState {
  /// Creates the state of an actor that sets its timeout for the first
  /// time, at version 1, as `setReceiveTimeout` does in the original.
  pub(crate) fn new(timeout: ReceiveTimeoutSetting) -> Self {
    Self(DomainReceiveTimeoutState::new(timeout.to_domain()))
  }

  /// The setting the actor asked for last.
  pub(crate) fn setting(&self) -> ReceiveTimeoutSetting {
    ReceiveTimeoutSetting::from_domain(self.0.setting())
  }

  /// The version of the state, for the comparison across one handling.
  pub(crate) fn version(&self) -> u32 {
    self.0.version()
  }

  /// The scheduled firing, when one is still to run.
  pub(crate) fn scheduled(&self) -> Option<(Duration, Duration)> {
    self.0.scheduled()
  }

  /// Records a new setting, as `setReceiveTimeout` does: the setting is
  /// replaced and the version advances; nothing is rescheduled here.
  pub(crate) fn set_receive_timeout(&mut self, timeout: ReceiveTimeoutSetting) {
    self.0.set_receive_timeout(timeout.to_domain());
  }

  /// Cancels the scheduled firing, as `cancelReceiveTimeoutTask` does.
  pub(crate) fn cancel_task(&mut self) {
    self.0.cancel_task();
  }

  /// Clears the scheduled firing without advancing the version.
  pub(crate) fn clear_scheduled(&mut self) {
    self.0.clear_scheduled();
  }

  /// Returns whether a check asked to reschedule `reschedule` arms a
  /// new firing.
  pub(crate) fn needs_schedule(&self, reschedule: bool) -> bool {
    self.0.needs_schedule(reschedule)
  }

  /// Runs `checkReceiveTimeout` against the pure domain state machine.
  pub(crate) fn check(&mut self, reschedule: bool, deadline: Option<Duration>) {
    self.0.check(reschedule, deadline);
  }

  /// Runs `checkReceiveTimeout` for a zero timeout and returns
  /// whether the caller must send the timeout at once.
  pub(crate) fn check_zero_timeout(&mut self, reschedule: bool) -> bool {
    self.0.check_zero_timeout(reschedule)
  }

  /// Moves the scheduled firing to a new deadline, keeping its timeout.
  pub(crate) fn move_deadline(&mut self, deadline: Duration) {
    self.0.move_deadline(deadline);
  }

  /// Marks the scheduled firing as fired.
  pub(crate) fn mark_fired(&mut self) {
    self.0.mark_fired();
  }
}

impl fmt::Debug for ReceiveTimeoutState {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.0.task() {
      | DomainReceiveTimeoutTask::Empty => {
        write!(
          formatter,
          "ReceiveTimeoutState {{ timeout: {:?}, task: Empty, version: {} }}",
          self.setting(),
          self.version()
        )
      },
      | DomainReceiveTimeoutTask::Scheduled { deadline, timeout } => {
        write!(
          formatter,
          "ReceiveTimeoutState {{ timeout: {:?}, task: Scheduled {{ deadline: {:?}, timeout: {:?} }}, version: {} }}",
          self.setting(),
          deadline,
          timeout,
          self.version()
        )
      },
      | DomainReceiveTimeoutTask::Fired => {
        write!(
          formatter,
          "ReceiveTimeoutState {{ timeout: {:?}, task: Fired, version: {} }}",
          self.setting(),
          self.version()
        )
      },
    }
  }
}
