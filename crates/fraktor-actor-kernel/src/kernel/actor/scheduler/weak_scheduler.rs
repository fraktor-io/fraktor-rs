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

//! Weak reference to the active [`Scheduler`](super::Scheduler) of an actor
//! system, supporting both the default wheel and an injected custom scheduler.

use core::time::Duration;

use super::{Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::sync::{Arc, Weak};

/// Non-owning handle to either the default [`LightArrayRevolverScheduler`] or a
/// custom [`Scheduler`] installed through `SchedulerSetup`.
///
/// Storing the two variants avoids unsized `Weak` coercion on targets without
/// pointer-sized atomics (`portable_atomic_util::Weak`).
#[derive(Clone)]
pub(crate) enum WeakScheduler {
  Wheel(Weak<LightArrayRevolverScheduler>),
  Custom(Weak<dyn Scheduler>),
}

impl WeakScheduler {
  /// Wraps a weak handle to the default revolving-wheel scheduler.
  pub(crate) fn wheel(weak: Weak<LightArrayRevolverScheduler>) -> Self {
    Self::Wheel(weak)
  }

  /// Wraps a weak handle to a custom scheduler installed via `SchedulerSetup`.
  pub(crate) fn custom(weak: Weak<dyn Scheduler>) -> Self {
    Self::Custom(weak)
  }

  /// Schedules `task` once after `delay` on the referenced scheduler, or
  /// returns `None` when the scheduler has already been dropped.
  pub(crate) fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Option<Result<Arc<dyn Cancellable>, ScheduleError>> {
    match self {
      | Self::Wheel(wheel) => wheel.upgrade().map(|scheduler| scheduler.schedule_once(delay, task, executor)),
      | Self::Custom(custom) => custom.upgrade().map(|scheduler| scheduler.schedule_once(delay, task, executor)),
    }
  }
}
