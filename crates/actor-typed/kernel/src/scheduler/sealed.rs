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

use alloc::sync::Arc;
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler as ClassicScheduler, SchedulerTask, TaskExecutor,
};

use super::Scheduler;
use crate::adapter::scheduler::TypedSchedulerOps;

/// Restricts typed scheduler implementations to the classic-backed adapter.
pub trait Sealed {}

/// Mirrors `org.apache.pekko.actor.typed.internal.adapter.SchedulerAdapter`.
pub(super) struct SchedulerAdapter {
  classic: Arc<dyn ClassicScheduler>,
}

impl SchedulerAdapter {
  pub(super) fn new(classic: Arc<dyn ClassicScheduler>) -> Self {
    Self { classic }
  }
}

impl Sealed for SchedulerAdapter {}

impl TypedSchedulerOps for SchedulerAdapter {
  fn to_classic(&self) -> Arc<dyn ClassicScheduler> {
    Arc::clone(&self.classic)
  }
}

impl Scheduler for SchedulerAdapter {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.classic.schedule_once(delay, task, executor)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.classic.schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.classic.schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }
}
