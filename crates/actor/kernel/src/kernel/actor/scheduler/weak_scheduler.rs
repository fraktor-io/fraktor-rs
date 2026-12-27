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

use super::extension::DedicatedSchedulers;
use super::{Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor};
use crate::kernel::sync::{Arc, Weak};

/// Non-owning handle to the scheduler of a system.
#[derive(Clone)]
pub(crate) struct WeakScheduler {
  selected: Selected,
  /// The schedulers of the extensions of that system.
  dedicated: Weak<DedicatedSchedulers>,
}

/// Either the default wheel or an injected custom scheduler.
#[derive(Clone)]
enum Selected {
  Wheel(Weak<LightArrayRevolverScheduler>),
  Custom(Weak<dyn Scheduler>),
}

impl WeakScheduler {
  pub(crate) fn wheel(weak: Weak<LightArrayRevolverScheduler>) -> Self {
    Self { selected: Selected::Wheel(weak), dedicated: Weak::new() }
  }

  pub(crate) fn custom(weak: Weak<dyn Scheduler>) -> Self {
    Self { selected: Selected::Custom(weak), dedicated: Weak::new() }
  }

  pub(super) fn with_dedicated(self, dedicated: Weak<DedicatedSchedulers>) -> Self {
    Self { dedicated, ..self }
  }

  /// Returns whether the caller is the own thread of the scheduler or of a dedicated
  /// one of an extension, running a task.
  pub(crate) fn is_ticking_here(&self) -> bool {
    let own = match &self.selected {
      | Selected::Wheel(wheel) => wheel.upgrade().is_some_and(|scheduler| scheduler.is_ticking_here()),
      | Selected::Custom(custom) => custom.upgrade().is_some_and(|scheduler| scheduler.is_ticking_here()),
    };
    own || self.dedicated.upgrade().is_some_and(|dedicated| dedicated.is_ticking_here())
  }

  pub(crate) fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Option<Result<Arc<dyn Cancellable>, ScheduleError>> {
    match &self.selected {
      | Selected::Wheel(wheel) => wheel.upgrade().map(|scheduler| scheduler.schedule_once(delay, task, executor)),
      | Selected::Custom(custom) => custom.upgrade().map(|scheduler| scheduler.schedule_once(delay, task, executor)),
    }
  }
}
