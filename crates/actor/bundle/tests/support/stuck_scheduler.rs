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

//! The scheduler of a user that fails as it cancels a task (#3871).

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};

/// The text of the panic of [`Task::cancel`].
pub(crate) const CANCEL_PANIC: &str = "the cancel of a task panics (expected)";

/// The delay of a timer that never fires. No task of the system itself waits that long.
pub(crate) const NEVER: Duration = Duration::from_secs(3600);

/// Runs no task, and cannot cancel one with the delay [`NEVER`].
pub(crate) struct StuckScheduler;

struct Task {
  is_stuck: bool,
}

impl Cancellable for Task {
  fn cancel(&self) -> bool {
    assert!(!self.is_stuck, "{CANCEL_PANIC}");
    true
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

impl Scheduler for StuckScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(Task { is_stuck: delay == NEVER }))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}
