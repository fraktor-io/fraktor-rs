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

//! Scheduling tasks on a typed actor system.

use alloc::sync::Arc;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler as ClassicScheduler, SchedulerTask, TaskExecutor,
};

use crate::adapter::scheduler::TypedSchedulerOps;

mod scheduler_adapter;

use scheduler_adapter::{SchedulerAdapter, Sealed};

/// The actor system's scheduler for one-shot and periodic tasks.
///
/// Mirrors `org.apache.pekko.actor.typed.Scheduler`. Use
/// [`Behaviors::with_timers`](crate::behavior::Behaviors::with_timers) to
/// schedule messages within an actor. The actor system and the classic
/// scheduler adapter supply implementations of this trait.
pub trait Scheduler: Sealed + TypedSchedulerOps + Send + Sync {
  /// Submits `task` to `executor` once after `delay`.
  ///
  /// # Errors
  ///
  /// Returns the underlying scheduler's error if it rejects the delay or has shut down.
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError>;

  /// Schedules `task` after `initial_delay`, with at least `delay` between
  /// completion of a round and the next round. A failed round ends the schedule.
  ///
  /// # Errors
  ///
  /// Returns the underlying scheduler's error if it rejects a delay or has shut down.
  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError>;

  /// Schedules `task` after `initial_delay` and targets one round per `interval`.
  /// A late round can shorten the next wait. Rounds run in order without overlap,
  /// and a failed round ends the schedule.
  ///
  /// # Errors
  ///
  /// Returns the underlying scheduler's error if it rejects a delay or has shut down.
  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError>;
}

pub(crate) fn adapt_classic(classic: Arc<dyn ClassicScheduler>) -> Arc<dyn Scheduler> {
  Arc::new(SchedulerAdapter::new(classic))
}
