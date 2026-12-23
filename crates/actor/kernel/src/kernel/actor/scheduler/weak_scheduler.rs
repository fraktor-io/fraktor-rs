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

//! Weak handle to the active [`Scheduler`](super::Scheduler) of a system.

use core::time::Duration;

use super::{Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::sync::{Arc, Weak};

/// Non-owning handle to either the default wheel or an injected custom scheduler.
#[derive(Clone)]
pub(crate) enum WeakScheduler {
  Wheel(Weak<LightArrayRevolverScheduler>),
  Custom(Weak<dyn Scheduler>),
}

impl WeakScheduler {
  pub(crate) fn wheel(weak: Weak<LightArrayRevolverScheduler>) -> Self {
    Self::Wheel(weak)
  }

  pub(crate) fn custom(weak: Weak<dyn Scheduler>) -> Self {
    Self::Custom(weak)
  }

  /// Returns whether the wheel moves on a thread of its own. Nothing tells it
  /// of a supplied scheduler, which a test may drive by hand.
  pub(crate) fn drives_itself(&self) -> bool {
    match self {
      | Self::Wheel(wheel) => wheel.upgrade().is_some_and(|scheduler| scheduler.drives_itself()),
      | Self::Custom(_) => false,
    }
  }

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
