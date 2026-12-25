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

//! The scheduler selected for a single actor system.

use alloc::string::String;
use core::any::Any;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadFactory;
use fraktor_actor_port::Clock;

use super::{LightArrayRevolverScheduler, Scheduler};
use crate::kernel::actor::actor_system::configuration::{SchedulerSettings, Settings};
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup, SchedulerSetup};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;

/// The wheel that drives dispatcher deadlines, the authoritative monotonic
/// clock shared with the executor, and, when distinct, the scheduler exposed
/// to actors.
pub(crate) struct SystemScheduler {
  pub(crate) wheel: Arc<LightArrayRevolverScheduler>,
  pub(crate) custom: Option<Arc<dyn Scheduler>>,
  pub(crate) clock: Option<Arc<dyn Clock>>,
  pub(crate) tick_duration_warning: Option<String>,
}

impl SystemScheduler {
  pub(crate) fn new(
    setup: &ActorSystemSetup,
    settings: &Settings,
    log: LogPublisher,
    thread_factory: Arc<dyn ThreadFactory>,
    boundary: &Arc<dyn ShardBoundary>,
    catcher: Option<Arc<dyn FailureCatcher>>,
  ) -> Self {
    let custom = setup
      .get::<SchedulerSetup>()
      .map(|scheduler_setup| scheduler_setup.create_scheduler(settings, log, thread_factory));
    if let Some(scheduler) = &custom {
      // A pre-constructed `LightArrayRevolverScheduler` fixes its clock at
      // construction (`LightArrayRevolverScheduler.scala:99-103`). Expose that
      // wheel's clock as the authoritative system clock so scheduler tasks and
      // executor timers cannot observe mismatched clocks even when `ClockSetup`
      // is also present (#2865).
      #[cfg(target_has_atomic = "ptr")]
      {
        let erased: Arc<dyn Any + Send + Sync> = scheduler.clone();
        if let Ok(wheel) = erased.downcast::<LightArrayRevolverScheduler>() {
          wheel.join_system(catcher);
          let clock = wheel.monotonic_clock();
          return Self { wheel, custom: None, clock, tick_duration_warning: None };
        }
      }
      #[cfg(not(target_has_atomic = "ptr"))]
      if let Some(wheel) = (scheduler.as_ref() as &dyn Any).downcast_ref::<LightArrayRevolverScheduler>() {
        wheel.join_system(catcher);
        let clock = wheel.monotonic_clock();
        return Self { wheel: Arc::new(wheel.clone_handle()), custom: None, clock, tick_duration_warning: None };
      }
    }
    let settings = setup.get::<SchedulerSettings>().copied().unwrap_or_else(SchedulerSettings::defaults);
    let (settings, _, tick_duration_warning) = settings.verified();
    let clock = setup.get::<ClockSetup>().map(ClockSetup::clock);
    let wheel =
      Arc::new(LightArrayRevolverScheduler::new_with_clock(settings, Arc::clone(boundary), catcher, clock.clone()));
    Self { wheel, custom, clock, tick_duration_warning }
  }
}
