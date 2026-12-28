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

//! The inhabitants of a thread pool dispatcher, the shutdown it schedules
//! once they are gone, and whether its executor exists (#1513).

use super::{LifecycleStep, ShutdownSchedule};

#[cfg(test)]
#[path = "dispatcher_lifecycle_test.rs"]
mod tests;

/// The lifecycle of one dispatcher's executor.
///
/// Mirrors the `inhabitants` count and the shutdown schedule of
/// `MessageDispatcher` (`AbstractDispatcher.scala:196-305`) together with
/// the lazy executor of `Dispatcher` (`Dispatcher.scala:52-56, 146-150`).
/// An inhabitant is an attached actor or a task that is running. Once the
/// last one leaves, the dispatcher schedules a shutdown after its
/// `shutdown-timeout`; the shutdown happens only if no inhabitant came back
/// meanwhile, and a caller holding an inhabitant gets a new executor after it.
///
/// Each step returns the [`LifecycleStep`] the kernel must take outside its
/// lock. The model is `crates/actor/kernel/specs/impl/dispatcher_lifecycle_impl.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct DispatcherLifecycle {
  inhabitants: u64,
  schedule: ShutdownSchedule,
  live: bool,
}

impl DispatcherLifecycle {
  /// A dispatcher without inhabitants, nothing scheduled, and no executor yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { inhabitants: 0, schedule: ShutdownSchedule::Unscheduled, live: false }
  }

  /// Returns the number of inhabitants.
  #[must_use]
  pub const fn inhabitants(&self) -> u64 {
    self.inhabitants
  }

  /// Returns the shutdown schedule marker.
  #[must_use]
  pub const fn schedule(&self) -> ShutdownSchedule {
    self.schedule
  }

  /// Returns whether the executor exists (or one is being made).
  #[must_use]
  pub const fn is_live(&self) -> bool {
    self.live
  }

  /// An actor attaches, or a task is handed over (`addInhabitants(+1)`).
  pub fn attach(&mut self) {
    self.inhabitants += 1;
  }

  /// An actor detaches, or a task ends (`addInhabitants(-1)` followed by
  /// `ifSensibleToDoSoThenScheduleShutdown`). Detaching with no inhabitant
  /// left changes nothing.
  pub fn detach(&mut self) -> LifecycleStep {
    if self.inhabitants == 0 {
      LifecycleStep::Nothing
    } else if self.inhabitants == 1 {
      self.inhabitants = 0;
      self.on_idle()
    } else {
      self.inhabitants -= 1;
      LifecycleStep::Nothing
    }
  }

  fn on_idle(&mut self) -> LifecycleStep {
    match self.schedule {
      | ShutdownSchedule::Unscheduled => {
        self.schedule = ShutdownSchedule::Scheduled;
        LifecycleStep::ScheduleShutdown
      },
      | ShutdownSchedule::Scheduled => {
        self.schedule = ShutdownSchedule::Rescheduled;
        LifecycleStep::Nothing
      },
      | ShutdownSchedule::Rescheduled => LifecycleStep::Nothing,
    }
  }

  fn shut_if_idle(&mut self) -> LifecycleStep {
    if self.inhabitants == 0 && self.live {
      self.live = false;
      LifecycleStep::ShutdownExecutor
    } else {
      LifecycleStep::Nothing
    }
  }

  /// The shutdown action the scheduler ran after `shutdown-timeout`
  /// (`shutdownAction.run`).
  pub fn shutdown_timer_fired(&mut self) -> LifecycleStep {
    match self.schedule {
      | ShutdownSchedule::Scheduled => {
        self.schedule = ShutdownSchedule::Unscheduled;
        self.shut_if_idle()
      },
      | ShutdownSchedule::Rescheduled => {
        self.schedule = ShutdownSchedule::Scheduled;
        LifecycleStep::ScheduleShutdown
      },
      | ShutdownSchedule::Unscheduled => LifecycleStep::Nothing,
    }
  }

  /// The scheduler refused the shutdown action, as after it closed, or
  /// dropped it without running it: an idle executor shuts down at once and
  /// the schedule returns to unscheduled (`scheduleShutdownAction`'s
  /// `IllegalStateException` branch). Pekko shuts down even when an
  /// inhabitant came back; the executor it shuts is then made again, so
  /// keeping it is the same to every caller.
  pub fn schedule_refused(&mut self) -> LifecycleStep {
    self.schedule = ShutdownSchedule::Unscheduled;
    self.shut_if_idle()
  }

  /// A caller that holds an inhabitant needs the executor. Returns
  /// [`LifecycleStep::CreateExecutor`] when none exists, and nothing when one
  /// does or when the caller holds no inhabitant: an executor is made only
  /// for work whose end schedules its shutdown again.
  pub fn ensure_executor(&mut self) -> LifecycleStep {
    if self.inhabitants == 0 || self.live {
      LifecycleStep::Nothing
    } else {
      self.live = true;
      LifecycleStep::CreateExecutor
    }
  }

  /// The system terminates: the executor shuts down whatever its
  /// inhabitants (design doc §4.3 T7).
  pub fn terminate(&mut self) -> LifecycleStep {
    if self.live {
      self.live = false;
      LifecycleStep::ShutdownExecutor
    } else {
      LifecycleStep::Nothing
    }
  }
}

impl Default for DispatcherLifecycle {
  fn default() -> Self {
    Self::new()
  }
}
