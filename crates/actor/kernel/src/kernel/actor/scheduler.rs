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

//! Platform-independent scheduling contracts and cancellation primitives.

mod already_cancelled;
mod atomic_cancellable;
mod cancellable;
pub mod extension;
mod fn_scheduler_task;
mod inline_task_executor;
mod light_array_revolver_scheduler;
mod not_cancellable;
mod repeat_control;
mod repeating_message_task;
mod round_up;
mod schedule_error;
#[cfg_attr(
  not(test),
  expect(dead_code, reason = "a port of a Pekko utility that no production code of the kernel uses yet (#1203)")
)]
mod scheduled_clock;
mod scheduled_tasks;
mod scheduler_log_event;
mod scheduler_task;
mod system_scheduler;
mod task_executor;
mod task_holder;
mod weak_scheduler;
pub(crate) mod wheel;
mod wheel_state;

use alloc::boxed::Box;
use core::any::Any;
use core::time::Duration;

use fraktor_actor_port::scheduler::SchedulerCloseError;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

pub use already_cancelled::AlreadyCancelled;
pub use atomic_cancellable::AtomicCancellable;
pub use cancellable::Cancellable;
pub use fn_scheduler_task::FnSchedulerTask;
pub use inline_task_executor::InlineTaskExecutor;
pub use light_array_revolver_scheduler::LightArrayRevolverScheduler;
pub(crate) use not_cancellable::NotCancellable;
pub use repeat_control::RepeatControl;
pub(crate) use repeating_message_task::RepeatingMessageTask;
pub(crate) use round_up::{round_up, wheel_deadline_rounded};
pub use schedule_error::ScheduleError;
pub(crate) use scheduler_log_event::SchedulerLogEvent;
pub use scheduler_task::SchedulerTask;
pub(crate) use system_scheduler::SystemScheduler;
pub use task_executor::TaskExecutor;
pub(crate) use task_holder::TaskHolder;
pub(crate) use weak_scheduler::WeakScheduler;

#[cfg(test)]
#[path = "scheduler_test.rs"]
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
  /// [`SchedulerTask::run`], and a round that returns [`RepeatControl::Stop`]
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
  /// [`SchedulerTask::run`], and a round that returns [`RepeatControl::Stop`]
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
  ///
  /// # Errors
  ///
  /// Returns [`SchedulerCloseError::TimedOut`] when the scheduler stopped waiting
  /// for its tick in progress, where Pekko's `close` throws a `TimeoutException`
  /// (`LightArrayRevolverScheduler.scala:199`). The scheduler has closed all the
  /// same. When the actor system is the caller, it publishes the error as an error
  /// of its default dispatcher, past the logging filter.
  fn close(&self) -> Result<(), SchedulerCloseError> {
    Ok(())
  }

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
