// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The scheduler of the materializer, as the stages of one hosted shell use it
//! (`PhasedFusingActorMaterializer.scala:460-473`).

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  scheduler::{FnSchedulerTask, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
  ActorContext,
};
use fraktor_stream_domain::async_time::TimerCadence;

use super::{ActorGraphInterpreterCommand, BoundaryEnvelope, TimerTask};
use crate::kernel::{
  boundary::SendBox,
  error::StreamError,
  stage::{AsyncInput, StageContext},
  sync::Arc,
};

/// Registers one scheduler task per timer. Each run of a task is an async callback of the stage of its
/// timer, and so a message of its own to the hosting actor (`GraphStage.scala:1959-1980,2002-2005`).
#[derive(Clone)]
pub(crate) struct TimerTasks {
  scheduler: Arc<dyn Scheduler>,
  executor: Arc<dyn TaskExecutor>,
  actor: ActorRef,
  shell_id: u64,
}

impl TimerTasks {
  /// Schedules for the shell `shell_id` of the actor that `context` belongs to.
  pub(crate) fn new(context: &ActorContext<'_>, shell_id: u64) -> Self {
    Self {
      scheduler: context.scheduler(),
      executor: context.default_task_executor(),
      actor: context.self_ref(),
      shell_id,
    }
  }

  /// Registers a task that runs `event` in `stage` after `initial_delay`, and then as `cadence` says.
  ///
  /// # Errors
  ///
  /// Returns the [`ScheduleError`] of the scheduler, where Pekko's scheduler throws.
  pub(crate) fn schedule(
    &self,
    stage: usize,
    initial_delay: Duration,
    cadence: TimerCadence,
    event: impl Fn(&mut StageContext<'_>) -> Result<(), StreamError> + Clone + Send + Sync + 'static,
  ) -> Result<TimerTask, ScheduleError> {
    let (actor, shell_id) = (self.actor.clone(), self.shell_id);
    let run = move || Self::send(&actor, shell_id, stage, event.clone());
    let task = Arc::from(Box::new(FnSchedulerTask::new(run)) as Box<dyn SchedulerTask>);
    let (scheduler, executor) = (&self.scheduler, self.executor.clone());
    let period = |nanos: i64| Duration::from_nanos(nanos.unsigned_abs());
    let registered = match cadence {
      | TimerCadence::Once => scheduler.schedule_once(initial_delay, task, executor),
      | TimerCadence::FixedDelay { interval_nanos } => {
        scheduler.schedule_with_fixed_delay(initial_delay, period(interval_nanos), task, executor)
      },
      | TimerCadence::FixedRate { interval_nanos } => {
        scheduler.schedule_at_fixed_rate(initial_delay, period(interval_nanos), task, executor)
      },
    };
    registered.map(TimerTask::new)
  }

  /// Fails `stage` with `error`, in a turn of its own.
  pub(crate) fn fail_stage(&self, stage: usize, error: ScheduleError) {
    Self::send(&self.actor, self.shell_id, stage, move |_| Err(StreamError::from_error(error)));
  }

  fn send(
    actor: &ActorRef,
    shell_id: u64,
    stage: usize,
    event: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) {
    let envelope = BoundaryEnvelope::new(shell_id, AsyncInput::callback(stage, Box::new(event)));
    actor.tell(ActorGraphInterpreterCommand::BoundaryEvent(SendBox::new(envelope)), actor.no_sender());
  }
}
