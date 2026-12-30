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

//! What an actor system makes before its first actor.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;

use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::thread::ThreadFactory;

use crate::kernel::actor::actor_system::configuration::{
  system_log_source, DebugSettings, LoggingSettings, Settings, SYSTEM_LOG_CLASS,
};
use crate::kernel::actor::actor_system::SystemPlatform;
use crate::kernel::actor::logging::filter::LoggingFilter;
use crate::kernel::actor::logging::{LogClass, LogPublisher};
use crate::kernel::actor::scheduler::SystemScheduler;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::event::EventStream;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, SpinLockFactory};

/// The parts of an actor system that do not need its actors.
///
/// Pekko's constructor makes them one after the other, and each may use those
/// before it: the start time and the factory of the threads
/// (`ActorSystem.scala:571, 926-927`), the event stream, which prints to the
/// standard output from then on (`:984-985`), the logging filter (`:987-990`),
/// the system's own log (`:991-994`), and the scheduler (`:996`). The
/// provider, and with it the first actor, comes after them (`:998`).
pub(crate) struct SystemParts {
  pub(crate) platform: SystemPlatform,
  /// What makes the locks that are taken in every turn of the system.
  pub(crate) locks: Arc<dyn LockFactory>,
  pub(crate) event_stream: EventStream,
  pub(crate) logging_filter: Arc<dyn LoggingFilter>,
  pub(crate) scheduler: Arc<SystemScheduler>,
  pub(crate) failure_catcher: Option<Arc<dyn FailureCatcher>>,
}

impl SystemParts {
  /// Makes the parts of the system `name` in Pekko's order.
  ///
  /// The functions of the user that make a filter and a scheduler run here. No
  /// system exists yet, so a panic of one reaches the creator of the system and
  /// leaves nothing to end.
  pub(crate) fn new(
    name: &str,
    boundary: &Arc<dyn ShardBoundary>,
    setup: &ActorSystemSetup,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
  ) -> Self {
    let locks = setup.get::<DispatcherPrerequisites>().map_or_else(
      || Arc::from(Box::new(SpinLockFactory) as Box<dyn LockFactory>),
      |prerequisites| Arc::clone(prerequisites.locks()),
    );
    let debug = setup.get::<DebugSettings>().copied().unwrap_or_else(DebugSettings::defaults);
    let logging = setup.get::<LoggingSettings>().copied().unwrap_or_else(LoggingSettings::defaults);
    let event_stream = EventStream::before_system(boundary, locks.new_lock(), debug.event_stream());
    event_stream.start_stdout_logger(logging.stdout_log_level());
    event_stream.set_logger_startup_timeout(logging.logger_startup_timeout());
    let logging_filter = event_stream.make_logging_filter(setup);
    let system_log = LogPublisher::with_filter(
      &event_stream,
      &system_log_source(name),
      LogClass::new(SYSTEM_LOG_CLASS),
      Arc::clone(&logging_filter),
    );
    let mut platform = SystemPlatform::read(&Arc::downgrade(boundary), name);
    if let Some(catcher) = failure_catcher.clone() {
      platform = platform.with_uncaught_handler(
        catcher,
        event_stream.bus(),
        event_stream.log_level_handle(),
        system_log.clone(),
      );
    }
    let settings = Settings::new(String::from(name), setup.clone(), boundary.user_name());
    let scheduler_threads: Arc<dyn ThreadFactory> =
      Arc::from(Box::new(platform.thread_factory().with_name(&format!("{name}-scheduler"))) as Box<dyn ThreadFactory>);
    let scheduler =
      SystemScheduler::new(setup, &settings, system_log, scheduler_threads, boundary, failure_catcher.clone());
    Self { platform, locks, event_stream, logging_filter, scheduler: Arc::new(scheduler), failure_catcher }
  }
}
