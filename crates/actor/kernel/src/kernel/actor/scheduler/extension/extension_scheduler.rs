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

//! The scheduler of an extension: the one of the system, or one of its own.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use core::time::Duration;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::actor_system::configuration::{SchedulerSettings, Settings};
use crate::kernel::actor::actor_system::{SystemPlatform, WeakActorSystem};
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::logging::{LogLevel, LogPublisher};
use crate::kernel::actor::scheduler::{
  Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerLogEvent, SchedulerTask,
  SystemScheduler, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;
use fraktor_actor_domain::extension::SchedulerChoice;
use fraktor_actor_port::thread::ThreadFactory;

#[cfg(test)]
#[path = "extension_scheduler_test.rs"]
mod tests;

/// Who closes the scheduler behind an [`ExtensionScheduler`].
enum Ownership {
  /// The system does. The extension only uses its scheduler.
  System,
  /// The extension does.
  Extension { closed: AtomicBool },
}

/// The scheduler of an extension that needs a tick of a certain length.
///
/// [`WeakActorSystem::start_extension_scheduler`] makes it. It mirrors
/// `Cluster.scheduler` (`Cluster.scala:168-205`). When the scheduler of the
/// system ticks at least as often as the extension needs, this hands every call
/// to it and [`close`](Scheduler::close) does nothing. Otherwise the extension
/// has a dedicated scheduler, which `close` ends. In both cases the scheduler of
/// the system goes on.
///
/// The extension closes it when it ends, as `Cluster.shutdown` does with
/// `closeScheduler`. The end of the system does not close a dedicated scheduler.
/// Dropping a dedicated wheel ends its thread as well, but runs no task that
/// [runs on close](SchedulerTask::runs_on_close).
///
/// [`WeakActorSystem::start_extension_scheduler`]: crate::kernel::actor::actor_system::WeakActorSystem::start_extension_scheduler
pub struct ExtensionScheduler {
  scheduler: Arc<SystemScheduler>,
  ownership: Ownership,
}

impl ExtensionScheduler {
  /// Returns the scheduler `system` for an extension that needs `settings`, or
  /// starts a dedicated one when `system` is too coarse.
  ///
  /// `setup` is the one of the system. As Pekko makes the class that the settings
  /// of the system name (`Cluster.scala:176-187`), a
  /// [`SchedulerSetup`](crate::kernel::actor::setup::SchedulerSetup) in it makes
  /// the dedicated scheduler too, from a setup with `settings`. A setup that hands
  /// out the scheduler of the system once more has made no other one, so the
  /// extension does not own it.
  pub(crate) fn start(
    system: Arc<SystemScheduler>,
    settings: SchedulerSettings,
    setup: ActorSystemSetup,
    platform: &SystemPlatform,
    boundary: &Arc<dyn ShardBoundary>,
    name_and_log: (&str, LogPublisher),
  ) -> Result<Self, ConfigurationError> {
    let max_frequency = system.as_scheduler().max_frequency();
    let needed_frequency = 1.0 / settings.tick_duration().as_secs_f64();
    if SchedulerChoice::decide(max_frequency.to_bits(), needed_frequency.to_bits()) == SchedulerChoice::System {
      return Ok(Self { scheduler: system, ownership: Ownership::System });
    }
    let (thread_name_suffix, log) = name_and_log;
    let thread_name = format!("{}-{thread_name_suffix}", platform.system_name());
    let setup = setup.with_setup(settings);
    let threads: Arc<dyn ThreadFactory> =
      Arc::from(Box::new(platform.thread_factory().with_name(&thread_name)) as Box<dyn ThreadFactory>);
    let settings = Settings::new(String::from(platform.system_name()), setup.clone(), boundary.user_name());
    let dedicated =
      SystemScheduler::new(&setup, &settings, log.clone(), threads, boundary, system.failure_catcher().cloned());
    if dedicated.is_same_as(&system) {
      return Ok(Self { scheduler: system, ownership: Ownership::System });
    }
    if let Some(warning) = dedicated.tick_duration_warning() {
      log.log(LogLevel::Warning, "{}", &[warning]);
    }
    if let Some(wheel) = dedicated.wheel() {
      wheel.set_timer_task_log(Arc::from(
        Box::new(move |event| Self::log(&log, event)) as Box<dyn Fn(SchedulerLogEvent) + Send + Sync>
      ));
      Self::start_thread(&thread_name, wheel, platform, &setup)?;
    }
    let dedicated = Arc::new(dedicated);
    system.add_dedicated(&dedicated);
    Ok(Self { scheduler: dedicated, ownership: Ownership::Extension { closed: AtomicBool::new(false) } })
  }

  /// Starts the thread of `wheel` where the one of the system would have one, too:
  /// on a platform with threads and something to wait on, unless the runtime leaves the
  /// time to the caller.
  fn start_thread(
    thread_name: &str,
    wheel: &Arc<LightArrayRevolverScheduler>,
    platform: &SystemPlatform,
    setup: &ActorSystemSetup,
  ) -> Result<(), ConfigurationError> {
    let signals = setup.get::<DispatcherPrerequisites>().map(|prerequisites| prerequisites.signals().as_ref());
    let follows_platform_clock = setup.get::<ClockSetup>().is_none() && platform.has_clock();
    let threads = platform.thread_factory();
    let goes_by_caller = platform.caller_keeps_time() || (signals.is_none() && !follows_platform_clock);
    if !threads.has_threads() || goes_by_caller {
      return Ok(());
    }
    let (threads, release_log) = threads.for_managed_thread(thread_name);
    let threads: Arc<dyn ThreadFactory> = Arc::from(Box::new(threads) as Box<dyn ThreadFactory>);
    let started = LightArrayRevolverScheduler::start_background(wheel, threads, signals);
    if let Some(release) = release_log {
      wheel.set_driver_log_release(release);
    }
    started.map_err(|refused| {
      let message = format!("unable to start the thread of the scheduler: {}", refused.cause());
      ConfigurationError::with_thrown(message, ErrorCause::from_payload(Box::new(refused)))
    })
  }

  /// Writes `event` to `log` with the texts of the scheduler of the system.
  fn log(log: &LogPublisher, event: SchedulerLogEvent) {
    match event {
      | SchedulerLogEvent::TaskFailed { message, cause_type, payload } => {
        log.error_with_failure(cause_type, message, payload, "exception while executing timer task");
      },
      | SchedulerLogEvent::DriverFailed { message, cause_type, payload } => {
        log.error_with_failure(cause_type, message, payload, "exception on LARS’ timer thread");
      },
      | SchedulerLogEvent::DriverGoesOn => log.log::<&str>(LogLevel::Info, "starting new LARS thread", &[]),
      | SchedulerLogEvent::DriverRestartFailed { message, cause_type, payload } => {
        log.error_with_failure(cause_type, message, payload, "LARS cannot start new thread, ship’s going down!");
      },
      | SchedulerLogEvent::CloseTimedOut { timeout } => {
        let text = format!("Future timed out after [{} milliseconds]", timeout.as_millis());
        log.error_with_failure("java.util.concurrent.TimeoutException", Some(text.clone()), None, &text);
      },
    }
  }

  /// Returns whether the extension has a scheduler of its own. Pekko's cluster
  /// logs this (`Cluster.scala:170-174`).
  pub fn is_dedicated(&self) -> bool {
    matches!(self.ownership, Ownership::Extension { .. })
  }
}

impl WeakActorSystem {
  /// Returns a scheduler for an extension that needs the tick of `settings`.
  ///
  /// Mirrors `Cluster.scheduler` (`Cluster.scala:168-205`). It is the scheduler of
  /// the system when that one ticks at least as often, by its
  /// [`max_frequency`](Scheduler::max_frequency). Otherwise a dedicated scheduler
  /// starts with `settings`, made as the one of the system is: with the same clock
  /// and failure catcher, or by the
  /// [`SchedulerSetup`](crate::kernel::actor::setup::SchedulerSetup) of the system.
  /// Its thread is called `<system>-<thread_name_suffix>-<number>`, and it writes to
  /// `log`. Where the system has no thread for its scheduler, the dedicated one
  /// moves when the system is driven.
  ///
  /// The extension calls [`close`](Scheduler::close) on the answer when it ends.
  /// That never closes the scheduler of the system.
  ///
  /// Only the tick decides. Pekko's cluster takes everything but the tick from the
  /// settings of the system. A caller that wants this reads them with
  /// [`read_setup`](Self::read_setup) and changes a copy.
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationError`] when the platform refuses the thread of the
  /// dedicated scheduler.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone, or when a dedicated scheduler is needed whose
  /// tick is shorter than a wheel supports, unless
  /// [`SchedulerSettings::error_on_tick_duration_verification_failed`] is off.
  ///
  /// # Examples
  ///
  /// ```
  /// use core::time::Duration;
  /// use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::SchedulerSettings, WeakActorSystem};
  /// use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
  /// use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
  /// use fraktor_actor_kernel::kernel::actor::scheduler::extension::ExtensionScheduler;
  ///
  /// fn cluster_scheduler(
  ///   system: &WeakActorSystem,
  ///   log: LogPublisher,
  /// ) -> Result<ExtensionScheduler, ConfigurationError> {
  ///   let settings = SchedulerSettings::new(Duration::from_millis(33)).with_ticks_per_wheel(512);
  ///   system.start_extension_scheduler(settings, "cluster-scheduler", log)
  /// }
  /// ```
  pub fn start_extension_scheduler(
    &self,
    settings: SchedulerSettings,
    thread_name_suffix: &str,
    log: LogPublisher,
  ) -> Result<ExtensionScheduler, ConfigurationError> {
    let executor = self.upgrade();
    let parts = self.shard_boundary().zip(self.read_setup(ActorSystemSetup::clone));
    let (boundary, setup) =
      parts.unwrap_or_else(|| panic!("the actor system {} is gone", executor.platform().system_name()));
    let system = executor.system_scheduler();
    ExtensionScheduler::start(system, settings, setup, executor.platform(), &boundary, (thread_name_suffix, log))
  }
}

/// Hands every call to the scheduler behind it, except [`close`](Scheduler::close).
impl Scheduler for ExtensionScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.scheduler.as_scheduler().schedule_once(delay, task, executor)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.scheduler.as_scheduler().schedule_with_fixed_delay(initial_delay, delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.scheduler.as_scheduler().schedule_at_fixed_rate(initial_delay, interval, task, executor)
  }

  /// Closes a dedicated scheduler, once. The scheduler of the system is not the
  /// extension's to close (`Cluster.scala:189-192`).
  fn close(&self) {
    if let Ownership::Extension { closed } = &self.ownership {
      if !closed.swap(true, Ordering::AcqRel) {
        self.scheduler.close();
      }
    }
  }

  fn is_ticking_here(&self) -> bool {
    self.scheduler.as_scheduler().is_ticking_here()
  }

  fn max_frequency(&self) -> f64 {
    self.scheduler.as_scheduler().max_frequency()
  }
}
