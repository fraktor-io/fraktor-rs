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

//! The way from a machine's timers to the scheduler of its system.

use alloc::string::String;
use core::fmt;
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::fsm::FsmTimerMode;
use crate::kernel::actor::scheduler::{Cancellable, ScheduleError};
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};

/// Why a timer of a machine did not start.
#[derive(Debug)]
pub(crate) enum TimerRefusal {
  /// The system has no monotonic clock to go by.
  NoClock,
  /// The scheduler refused the timer.
  Scheduler(ScheduleError),
}

impl fmt::Display for TimerRefusal {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoClock => {
        formatter.write_str("FSM timer: a finite FSM timer needs a monotonic clock, but this system has none")
      },
      | Self::Scheduler(error) => error.fmt(formatter),
    }
  }
}

/// The actor of a machine and the system it runs in.
///
/// A named timer may be started without the context of the actor, so the named
/// timers keep this.
pub(crate) struct TimerPort {
  shared: Weak<SharedTables>,
  machine: ActorRef,
}

impl TimerPort {
  pub(crate) fn new(shared: Weak<SharedTables>, machine: ActorRef) -> Self {
    Self { shared, machine }
  }

  /// Has the scheduler send `message` to the machine. It has no sender
  /// (`FSM.scala:138-150`).
  pub(super) fn schedule(
    &self,
    message: Message,
    delay: Duration,
    mode: FsmTimerMode,
  ) -> Result<Arc<dyn Cancellable>, TimerRefusal> {
    match self.shared.upgrade() {
      | Some(shared) => shared.schedule_fsm_message(&self.machine, message, shared.dead_letters(), delay, mode),
      | None => Err(TimerRefusal::Scheduler(ScheduleError::SchedulerShutDown(String::from(
        "cannot enqueue after timer shutdown",
      )))),
    }
  }

  /// Returns whether `pekko.actor.debug.fsm` is on.
  pub(super) fn debug_event(&self) -> bool {
    self.shared.upgrade().is_some_and(|shared| shared.debug_settings().fsm())
  }

  /// Logs a line from the machine at the debug level. `line` is built only when
  /// the level is on.
  pub(super) fn log_debug(&self, line: impl FnOnce() -> String) {
    if let Some(shared) = self.shared.upgrade() {
      if shared.is_debug_enabled() {
        shared.publish_debug(&self.machine, &line());
      }
    }
  }
}
