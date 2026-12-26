// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A scheduler that lets a system start although no other clock is there.

use core::time::Duration;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  AlreadyCancelled, Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};

/// Accepts every task and runs none. A system with this scheduler on a boundary
/// without a clock has no clock that its other parts could read.
pub(crate) struct IdleScheduler;

impl IdleScheduler {
  /// Returns a setup with nothing but this scheduler.
  pub(crate) fn setup() -> ActorSystemSetup {
    ActorSystemSetup::empty().with_setup(SchedulerSetup::new(|_, _, _| Arc::new(Self) as Arc<dyn Scheduler>))
  }
}

impl Scheduler for IdleScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}
