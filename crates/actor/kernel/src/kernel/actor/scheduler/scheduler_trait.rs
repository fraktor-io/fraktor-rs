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

//! Platform-independent [`Scheduler`] trait.

use alloc::boxed::Box;
use core::any::Any;
use core::time::Duration;

use super::{Cancellable, FnSchedulerTask, RepeatingMessageTask, ScheduleError, SchedulerTask, TaskExecutor};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "scheduler_trait_test.rs"]
mod tests;

/// Schedules one-shot and repeating tasks or actor messages.
///
/// Mirrors `org.apache.pekko.actor.Scheduler`. Repeating message helpers stop
/// automatically once `receiver`'s mailbox is closed, matching Pekko's
/// `receiver.isTerminated` check.
///
/// A `dyn Scheduler` upcasts to `dyn Any`, so a caller can recover the concrete
/// scheduler a system runs on, as Pekko's typed `ManualTime.apply` matches
/// `system.scheduler` against `ExplicitlyTriggeredScheduler`
/// (`ManualTime.scala:45-48`).
pub trait Scheduler: Any + Send + Sync {
  /// Schedules `task` to run once after `delay`.
  ///
  /// # Errors
  ///
  /// Returns [`ScheduleError::DelayTooLong`] when `delay` exceeds the range of
  /// the scheduler, [`ScheduleError::SchedulerShutDown`] once the scheduler
  /// has shut down, and, when `delay` is zero,
  /// [`ScheduleError::TaskRefused`] if `executor` does not take the task and
  /// [`ScheduleError::TaskKeptWithoutThread`] if it keeps the task without a
  /// thread, so that the task may still run.
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError>;

  /// Schedules `task` repeatedly, waiting `delay` after each execution finishes.
  ///
  /// Each round runs [`SchedulerTask::run_repeating`], not
  /// [`SchedulerTask::run`], and a round that returns [`RepeatControl::Stop`](super::RepeatControl::Stop)
  /// is the last one: no further round is scheduled. The message helpers rely
  /// on this to stop once `receiver` terminates.
  ///
  /// # Errors
  ///
  /// Returns [`ScheduleError::InvalidPeriod`] when `delay` is zero. Returns
  /// [`ScheduleError::DelayTooLong`] when `initial_delay` or `delay` exceeds
  /// the range of the scheduler, [`ScheduleError::SchedulerShutDown`] once
  /// the scheduler has shut down, and, when `initial_delay` is zero,
  /// [`ScheduleError::TaskRefused`] if `executor` does not take the task and
  /// [`ScheduleError::TaskKeptWithoutThread`] if it keeps the task without a
  /// thread, so that the task may still run.
  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError>;

  /// Schedules `task` repeatedly at a fixed `interval`, compensating for drift.
  ///
  /// Each round runs [`SchedulerTask::run_repeating`], not
  /// [`SchedulerTask::run`], and a round that returns [`RepeatControl::Stop`](super::RepeatControl::Stop)
  /// is the last one: no further round is scheduled. The message helpers rely
  /// on this to stop once `receiver` terminates.
  ///
  /// # Errors
  ///
  /// Returns [`ScheduleError::InvalidPeriod`] when `interval` is zero. Returns
  /// [`ScheduleError::DelayTooLong`] when `initial_delay` or `interval` exceeds
  /// the range of the scheduler, [`ScheduleError::SchedulerShutDown`] once
  /// the scheduler has shut down, and, when `initial_delay` is zero,
  /// [`ScheduleError::TaskRefused`] if `executor` does not take the task and
  /// [`ScheduleError::TaskKeptWithoutThread`] if it keeps the task without a
  /// thread, so that the task may still run.
  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError>;

  /// Schedules `message` to be sent once to `receiver` after `delay`.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of [`schedule_once`](Self::schedule_once).
  fn schedule_once_message(
    &self,
    delay: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let task = Arc::from(Box::new(FnSchedulerTask::new(move || {
      receiver.send_message(message.clone(), sender.clone());
    })) as Box<dyn SchedulerTask>);
    self.schedule_once(delay, task, executor)
  }

  /// Schedules `message` to be sent repeatedly to `receiver` with a fixed
  /// `delay` between sends, stopping automatically once `receiver` terminates.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of
  /// [`schedule_with_fixed_delay`](Self::schedule_with_fixed_delay).
  fn schedule_with_fixed_delay_message(
    &self,
    initial_delay: Duration,
    delay: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let task = Arc::from(Box::new(RepeatingMessageTask::new(receiver, message, sender)) as Box<dyn SchedulerTask>);
    self.schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  /// Schedules `message` to be sent repeatedly to `receiver` at a fixed
  /// `interval`, stopping automatically once `receiver` terminates.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of
  /// [`schedule_at_fixed_rate`](Self::schedule_at_fixed_rate).
  fn schedule_at_fixed_rate_message(
    &self,
    initial_delay: Duration,
    interval: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let task = Arc::from(Box::new(RepeatingMessageTask::new(receiver, message, sender)) as Box<dyn SchedulerTask>);
    self.schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }

  /// Releases scheduler resources when the owning actor system terminates.
  /// Schedulers without a shutdown lifecycle need no action.
  fn close(&self) {}

  /// Returns `true` when the caller is running on this scheduler's own
  /// background tick thread.
  ///
  /// Hand-driven schedulers return `false` (the default) so that tasks
  /// submitted to the system's default task executor run inline before the
  /// manual drive returns.
  fn is_ticking_here(&self) -> bool {
    false
  }

  /// Returns the maximum scheduling frequency in Hz (`1.0 / tick_duration`).
  fn max_frequency(&self) -> f64;
}
