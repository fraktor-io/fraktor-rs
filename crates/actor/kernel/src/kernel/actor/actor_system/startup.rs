// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Startup and construction entries of an actor system.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use fraktor_actor_domain::actor::ClockVerdict;
use fraktor_actor_domain::actor_system::SchedulerThreadDecision;
use fraktor_actor_port::thread::ThreadFactory;
use fraktor_actor_port::{supervision::FailureCatcher, DeadLetterTrampoline};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::actor_ref_provider::SystemProvider;
use crate::kernel::actor::actor_system::configuration::FatalErrorSettings;
use crate::kernel::actor::actor_system::configuration::LoggingSettings;
use crate::kernel::actor::actor_system::extensions::ExtensionAccess;
use crate::kernel::actor::actor_system::weak_actor_system::WeakActorSystem;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::actor_system::InvalidActorSystemNameError;
use crate::kernel::actor::actor_system::SystemParts;
use crate::kernel::actor::actor_system::SystemPlatform;
use crate::kernel::actor::dead_letter::AllDeadLetters;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::DeadLetterLogLimit;
use crate::kernel::actor::dead_letter::DeadLetterSettings;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::deploy::Deployer;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::extension::ExtensionError;
use crate::kernel::actor::extension::ExtensionPreparation;
use crate::kernel::actor::extension::LibraryExtension;
use crate::kernel::actor::logging::LoggersSetup;
use crate::kernel::actor::scheduler::LightArrayRevolverScheduler;
use crate::kernel::actor::scheduler::SystemScheduler;
use crate::kernel::actor::setup::ActorProtocol;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::setup::BootstrapSetup;
use crate::kernel::actor::setup::ClockSetup;
use crate::kernel::actor::setup::SchedulerSetup;
use crate::kernel::actor::supervision::DescribingCatcher;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureDescriptions;
use crate::kernel::actor::Dropped;
use crate::kernel::actor::Props;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::dispatch::Dispatchers;
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::dispatch::INTERNAL_DISPATCHER_ID;
use crate::kernel::executor::Executor;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::executor::SharedTables;
use crate::kernel::runtime_setup::PreparedBoundary;
use crate::kernel::sync::Arc;
use fraktor_actor_domain::actor::Address;

#[cfg(test)]
#[path = "startup_test.rs"]
mod tests;

/// The default protocol of the address a local actor system answers on.
const DEFAULT_LOCAL_PROTOCOL: ActorProtocol = ActorProtocol::Fraktor;

/// How many runs the start of a hand-driven system makes at most, once for the actors
/// it starts itself and once, with system messages only, for its extensions (#2875).
///
/// The start ends when no such run is left. Only work that never ends, such as a
/// guardian that keeps telling itself something, reaches this limit.
/// Pekko needs none, because its dispatchers run that work on other threads
/// while `_start` returns (`ActorSystem.scala:1090-1112`).
const MAX_STARTUP_RUNS: usize = 16_384;

impl ActorSystem {
  /// Creates a running actor system with the given name, whose actors share
  /// `boundary` as the edge of their shard.
  ///
  /// The actors run under the panic catcher `boundary.failure_catcher()`
  /// returns, when it returns one, as [`with_setup`](Self::with_setup) wires
  /// it. The system holds an empty [`ActorSystemSetup`].
  ///
  /// The system creates the extensions libraries registered with
  /// [`library_extension!`](crate::library_extension) before it returns,
  /// as every constructor does.
  ///
  /// # Panics
  ///
  /// Panics with the message of [`InvalidActorSystemNameError`] when
  /// `name` is not made of word characters, as `ActorSystem(name)` throws
  /// (`ActorSystem.scala:837-840`). Every other constructor checks the name
  /// in the same way; [`try_new`](Self::try_new) returns the error instead.
  ///
  /// Panics, after terminating the half-started system, when a registered
  /// extension fails to be created or the registrations cannot be read.
  /// [`with_extensions`](Self::with_extensions) returns that failure
  /// instead.
  ///
  /// Panics when the platform refuses the thread of the scheduler, as
  /// `ActorSystem(name)` throws (`ActorSystem.scala:996`), and when `boundary`
  /// has no monotonic clock. No system is created then.
  /// [`try_with_setup`](Self::try_with_setup) returns that failure instead.
  pub fn new(name: &str, boundary: Arc<dyn ShardBoundary>) -> Self {
    Self::with_setup(name, boundary, ActorSystemSetup::empty())
  }

  /// Creates a running actor system as [`new`](Self::new) does, or returns
  /// the error that refuses `name`.
  ///
  /// Mirrors `ActorSystem(name)` with the original's
  /// `IllegalArgumentException` as a value: a name matches
  /// `^[a-zA-Z0-9][a-zA-Z0-9-_]*$`, ASCII only.
  ///
  /// # Errors
  ///
  /// Returns [`InvalidActorSystemNameError`] when `name` is not made of
  /// word characters. No system is created then.
  ///
  /// # Panics
  ///
  /// The error stands for the name only. This panics in every other case in
  /// which [`new`](Self::new) does.
  pub fn try_new(name: &str, boundary: Arc<dyn ShardBoundary>) -> Result<Self, InvalidActorSystemNameError> {
    InvalidActorSystemNameError::check(name)?;
    Ok(Self::new(name, boundary))
  }

  /// Creates a running actor system as [`new`](Self::new) does, holding
  /// `setup` for [`setup`](Self::setup) to return.
  ///
  /// Mirrors `ActorSystem(name, setup)`. Most setups only keep their
  /// values for later reads, but a setup can affect how the system
  /// runs: a [`DispatchSettings`] in the setup is installed on the
  /// executor, whose spawn-time resolution then bounds the stash and
  /// mailbox capacities of the actors it names.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not made of word characters, as
  /// [`new`](Self::new) does, before anything of the system is created.
  /// Panics in the same way on an invalid dispatcher shutdown timeout, when `setup`
  /// brings a [runtime](crate::kernel::actor::setup::Setup::runtime_source) next to
  /// `boundary`, when the
  /// platform refuses the thread of the scheduler (`ActorSystem.scala:996`), and
  /// when neither `boundary` nor `setup` supplies a monotonic clock, or when the
  /// selected provider of the actor references cannot be made.
  /// Panics, after terminating the half-started system, when a configured
  /// logger fails to start (`ActorSystem.scala:1106-1110`) or when a library
  /// extension fails.
  /// Use [`try_with_setup`](Self::try_with_setup) to receive configuration errors.
  pub fn with_setup(name: &str, boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup) -> Self {
    Self::start(name, Some(boundary), setup, None).with_library_extensions()
  }

  /// Creates a running actor system without a setup, on the runtime linked into the
  /// binary as its [default](crate::kernel::runtime_setup::DEFAULT_RUNTIMES).
  ///
  /// Mirrors `ActorSystem.create(name)` (`ActorSystem.scala:201`).
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] as
  /// [`create_with_setup`](Self::create_with_setup) does.
  pub fn create(name: &str) -> Result<Self, ConfigurationError> {
    Self::create_with_setup(name, ActorSystemSetup::empty())
  }

  /// Creates a running actor system from `setup`, on the runtime that a setup in
  /// it brings.
  ///
  /// Mirrors `ActorSystem.create(name, setups)` (`ActorSystem.scala:207, 277-284`).
  /// `setup` is a set of setups or a single one. A set that brings no
  /// [runtime](crate::kernel::actor::setup::Setup::runtime_source) starts the system
  /// on the runtime linked into the binary as its
  /// [default](crate::kernel::runtime_setup::DEFAULT_RUNTIMES).
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when `name` is not made of word characters,
  /// before the runtime is asked for anything. Returns it as well when there is no
  /// runtime to start on, or more than one default, when the runtime refuses, when
  /// a library extension fails to load, and in every case in which
  /// [`try_with_setup`](Self::try_with_setup) does. A system that has started by
  /// then is terminated.
  pub fn create_with_setup(name: &str, setup: impl Into<ActorSystemSetup>) -> Result<Self, ConfigurationError> {
    let system = Self::try_start(name, None, setup.into(), None)?;
    system.try_with_library_extensions(|_| Ok(())).map_err(|error| {
      let message = format!("the library extensions failed to load: {error}");
      ConfigurationError::with_thrown(message, ErrorCause::from_payload(Box::new(error)))
    })
  }

  /// Creates a running actor system as
  /// [`create_with_setup`](Self::create_with_setup) does.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] in the same cases.
  pub fn try_create_with_setup(name: &str, setup: impl Into<ActorSystemSetup>) -> Result<Self, ConfigurationError> {
    Self::create_with_setup(name, setup)
  }

  /// Creates a running actor system with `setup`, returning a
  /// [`ConfigurationError`] when a configured logger or the thread of the
  /// scheduler fails to start.
  ///
  /// Mirrors `ActorSystemImpl._start` (`ActorSystem.scala:1090-1111`): if
  /// `eventStream.startDefaultLoggers` fails during `provider.init`, the
  /// half-started system is terminated before the error is returned.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when any configured logger fails to
  /// start within `pekko.logger-startup-timeout` or a dispatcher shutdown
  /// timeout exceeds the range of the default scheduler. A scheduler from a
  /// [`SchedulerSetup`] judges its delays itself.
  ///
  /// Returns it as well when the system would have no monotonic clock:
  /// `boundary` reports no [`monotonic_time`](ShardBoundary::monotonic_time), and
  /// `setup` has neither a [`ClockSetup`] nor a [`SchedulerSetup`]. Such a system
  /// could not schedule anything, and no system of Pekko is without a clock.
  ///
  /// Returns it as well when the [`BootstrapSetup`] selects a provider of the
  /// actor references other than
  /// [`ProviderSelection::Local`](crate::kernel::actor::ProviderSelection::Local)
  /// without its factory, or when that factory fails. The message names a
  /// selection without a factory.
  ///
  /// Returns it as well when `setup` brings a
  /// [runtime](crate::kernel::actor::setup::Setup::runtime_source). The system runs
  /// on `boundary`, so it cannot run there too.
  ///
  /// Returns it as well when the platform refuses the thread of the scheduler,
  /// which leaves no system to terminate (`ActorSystem.scala:996`). The
  /// [`NoThread`](fraktor_actor_port::thread::NoThread) is then the cause, which
  /// [`with_cause_ref`](ConfigurationError::with_cause_ref) reads.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not made of word characters or when a library
  /// extension fails to load.
  pub fn try_with_setup(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
  ) -> Result<Self, ConfigurationError> {
    Self::try_start(name, Some(boundary), setup, None).map(Self::with_library_extensions)
  }

  /// Starts the system without creating any extension. Every public
  /// constructor creates the library extensions after this.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not made of word characters, before anything of
  /// the system is created, and with every error of
  /// [`try_start`](Self::try_start).
  pub(super) fn start(
    name: &str,
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    guardian: Option<Props>,
  ) -> Self {
    Self::try_start(name, boundary, setup, guardian).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Starts the system on `boundary`, or without one on the runtime that `setup`
  /// or the binary has for it, and creates no extension. The failure catcher is
  /// the one of the boundary.
  ///
  /// The name is checked first, so that a refused name leaves the runtime as it
  /// was. It is an error like any other where the caller passes no boundary, and a
  /// panic for the constructors that take one.
  pub(super) fn try_start(
    name: &str,
    boundary: Option<Arc<dyn ShardBoundary>>,
    setup: ActorSystemSetup,
    guardian: Option<Props>,
  ) -> Result<Self, ConfigurationError> {
    if boundary.is_none() {
      InvalidActorSystemNameError::check(name).map_err(|error| ConfigurationError::new(error.to_string()))?;
    }
    Self::require_valid_name(name);
    let prepared = PreparedBoundary::select(boundary, setup)?;
    let catcher = prepared.boundary().failure_catcher();
    Self::try_start_on(name, prepared, guardian, catcher)
  }

  /// Starts the system on `prepared` without creating any extension, returning a
  /// [`ConfigurationError`] if the system has no clock, or its provider or the
  /// thread of the scheduler fails to start, or, after terminating the system, if a configured
  /// logger does. The system keeps `failure_catcher`, or none, for as long as it
  /// lives.
  fn try_start_on(
    name: &str,
    prepared: PreparedBoundary,
    guardian: Option<Props>,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
  ) -> Result<Self, ConfigurationError> {
    Self::require_valid_name(name);
    let runs_itself = prepared.runs_itself();
    let caller_keeps_time = prepared.caller_keeps_time();
    let (boundary, setup) = prepared.into_parts();
    let setup = setup.with_module_dispatchers();
    let fatal_error_settings = setup.get::<FatalErrorSettings>().copied().unwrap_or_default();
    let raw_catcher = failure_catcher;
    let described_catcher = raw_catcher.as_ref().map(|catcher| Self::described(Arc::clone(catcher), &setup));
    let boundary_weak = Arc::downgrade(&boundary);
    let mut parts = SystemParts::new(name, &boundary, &setup, described_catcher);
    parts.platform = parts.platform.with_runs_itself(runs_itself).with_caller_keeps_time(caller_keeps_time);
    // Pekko stops the scheduler when provider or later constructor work throws
    // (`ActorSystem.scala:1007-1011`). Once `Self` is built below, its `Drop`
    // owns teardown instead.
    let mut stop_scheduler = StopSchedulerOnUnwind::new(Arc::clone(&parts.scheduler));
    if let Some(dispatchers) = setup.get::<Dispatchers>() {
      // The longest delay is a limit of the wheel
      // (LightArrayRevolverScheduler.scala:248-253).
      if let Some(wheel) = parts.scheduler.wheel() {
        dispatchers.validate_shutdown_timeouts(wheel.tick_duration())?;
      }
      dispatchers.validate_interceptors()?;
    }
    Self::validate_startup_dispatchers(&setup)?;
    SharedTables::verify_startup_executors(&setup, &*boundary).map_err(ConfigurationError::new)?;
    Self::require_clock(&parts.platform, &setup)?;
    // Pekko makes the scheduler, and so starts its thread, before the
    // provider, dispatchers, guardians, loggers, and extensions
    // (ActorSystem.scala:996-1017, LightArrayRevolverScheduler.scala:267, 373).
    // What they schedule runs while the system still starts, the thread has
    // the first number, and `drives_itself()` is already true before any actor
    // can exist or register a receive timeout.
    if let Some(wheel) = parts.scheduler.wheel() {
      Self::start_scheduler_thread(name, wheel, &parts.platform, &setup)?;
    }
    // The provider comes after the scheduler and before every actor
    // (ActorSystem.scala:996-1011).
    let bootstrap = setup.get::<BootstrapSetup>();
    let protocol = bootstrap.and_then(BootstrapSetup::protocol).unwrap_or(DEFAULT_LOCAL_PROTOCOL);
    let provider = SystemProvider::select(Self::root_path(protocol, name), bootstrap)?;
    let event_stream = parts.event_stream.clone();
    let logging_filter = Arc::clone(&parts.logging_filter);
    let extensions = ExtensionAccess::owned(&setup);
    let executor = Arc::new_cyclic(|self_handle| {
      Executor::new_for_system(
        provider,
        boundary,
        parts,
        raw_catcher,
        fatal_error_settings,
        &setup,
        guardian,
        self_handle.clone(),
        Some(extensions.downgrade()),
      )
    });
    let when_terminated = Executor::lend(&executor, |executor| executor.termination_future());
    let dead_letters = Executor::lend(&executor, |executor| executor.dead_letters_weak());
    let scheduler = Executor::lend(&executor, |executor| executor.system_scheduler());
    let default_task_executor = Executor::lend(&executor, |executor| executor.default_task_executor());
    let execution_context = Executor::lend(&executor, |executor| executor.execution_context());
    let system = WeakActorSystem::new(
      name.to_string(),
      Arc::downgrade(&executor),
      boundary_weak.clone(),
      dead_letters.clone(),
      Arc::downgrade(&scheduler),
      Arc::downgrade(&default_task_executor),
    );
    event_stream.join_system(system);
    Executor::lend(&executor, |executor| executor.set_event_stream(event_stream.clone()));
    Executor::lend(&executor, |executor| executor.set_dead_letter_bus(event_stream.downgrade()));
    // The four dead letter classes are subclasses of the AllDeadLetters
    // channel, as the trait links declare in Pekko.
    event_stream.declare_subclass::<DeadLetter, AllDeadLetters>();
    event_stream.declare_subclass::<SuppressedDeadLetter, AllDeadLetters>();
    event_stream.declare_subclass::<Dropped, AllDeadLetters>();
    event_stream.declare_subclass::<UnhandledMessage, AllDeadLetters>();
    let platform = executor.platform().clone();
    event_stream.set_logging_filter(logging_filter);
    stop_scheduler.disarm();
    let mut system = Self {
      name: name.to_string(),
      executor,
      when_terminated,
      platform,
      boundary: boundary_weak,
      dead_letters,
      scheduler,
      default_task_executor,
      execution_context,
      event_stream,
      setup,
      extensions,
    };
    // LocalActorRefProvider.init starts `/`, `/user`, and `/system` and wires
    // `/system` watching `/user` and `/` watching `/system` before the default
    // loggers (`ActorRefProvider.scala:620-628`).
    Executor::lend(&system.executor, |executor| executor.start_guardians());
    // A system whose typed use is fixed at creation prepares the extension on
    // every host here: the logging filter cannot reach the system, and the
    // configured loggers come later. Only a guardian that was given to the
    // system can meet it with an access of its own, and it then waits as any
    // concurrent first access does. Pekko loads the receptionist with the
    // library extensions after the loggers (ActorSystem.scala:1095-1104,
    // actor-typed reference.conf:20-21). A panicking factory unwinds out of
    // the constructor, and dropping the half-started system terminates it.
    if let Some(preparation) = system.setup.get::<ExtensionPreparation>().cloned() {
      if let Err(error) = preparation.run(&system) {
        let message = format!("extension preparation failed: {error}");
        system.terminate();
        return Err(ConfigurationError::with_thrown(message, ErrorCause::from_payload(Box::new(error))));
      }
    }
    // Pekko ActorSystemImpl._start (ActorSystem.scala:1093-1110) calls
    // provider.init(this), which invokes eventStream.startDefaultLoggers(this)
    // (ActorRefProvider.scala:626). On failure, _start terminates the system
    // and rethrows the ConfigurationError.
    let loggers_setup = system.setup.get::<LoggersSetup>().cloned().unwrap_or_default();
    let logging = system.setup.get::<LoggingSettings>().copied().unwrap_or_else(LoggingSettings::defaults);
    if let Err(error) = system.event_stream.start_configured_loggers(&loggers_setup, logging.log_level()) {
      system.terminate();
      return Err(error);
    }
    // The rest of `provider.init(this)` of a provider that is built on the local one
    // (RemoteActorRefProvider.scala:235-283). No lock is held, so it can start actors.
    let provider = Arc::clone(system.executor.provider());
    if let Err(error) = provider.init(&system) {
      system.terminate();
      return Err(error);
    }
    // Pekko ActorSystemImpl._start (ActorSystem.scala:1099-1101): the
    // listener when log-dead-letters > 0, then the unsubscriber.
    let settings = system.setup.get::<DeadLetterSettings>().copied().unwrap_or_else(DeadLetterSettings::defaults);
    if settings.limit() != DeadLetterLogLimit::Off {
      system.start_dead_letter_listener(settings);
    }
    system.event_stream.start_unsubscriber();
    // The pools of a system that runs itself take what the start has sent its actors,
    // as in Pekko. A caller that drives its system gets one that has no work left
    // (#256), unless its own guardian always has some.
    if !runs_itself {
      Executor::lend(&system.executor, |executor| executor.drive_at_most(MAX_STARTUP_RUNS));
    }
    Ok(system)
  }

  /// Validates that both `pekko.actor.internal-dispatcher` and
  /// `pekko.actor.default-dispatcher` resolve to concrete dispatchers,
  /// matching Pekko's eager lookup in `Dispatchers.internalDispatcher`
  /// (`Dispatchers.scala:136`) and `ActorSystemImpl.dispatcher`
  /// (`ActorSystem.scala:1029`, `Dispatchers.scala:129, 149-189`).
  fn validate_startup_dispatchers(setup: &ActorSystemSetup) -> Result<(), ConfigurationError> {
    let Some(settings) = setup.get::<DispatchSettings>() else {
      return Ok(());
    };
    let dispatchers = setup.get::<Dispatchers>().cloned().unwrap_or_default();
    let deployer = setup.get::<Deployer>();
    let fallback_exists = |target: &str| {
      dispatchers.has_dispatcher(target) || deployer.is_some_and(|deployer| deployer.has_pool_dispatcher(target))
    };
    for id in [INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID] {
      match settings.resolve_dispatcher_with_fallback(id, fallback_exists) {
        | Ok(Some(("", _))) => {
          return Err(ConfigurationError::new(format!("the dispatcher [{id}] leads to the empty dispatcher name")));
        },
        | Ok(_) => {},
        | Err(error) => return Err(ConfigurationError::new(error.to_string())),
      }
    }
    Ok(())
  }

  /// Refuses a system without a clock.
  ///
  /// No system of Pekko is without one. Its scheduler reads `System.nanoTime` or
  /// the override of a subclass (`LightArrayRevolverScheduler.scala:103, 218`), so
  /// every open scheduler takes a delayed task. A scheduler from a
  /// [`SchedulerSetup`] goes by its own clock.
  fn require_clock(platform: &SystemPlatform, setup: &ActorSystemSetup) -> Result<(), ConfigurationError> {
    let has_clock_setup = setup.get::<ClockSetup>().is_some();
    let has_scheduler_setup = setup.get::<SchedulerSetup>().is_some();
    match ClockVerdict::decide(platform.has_clock(), has_clock_setup, has_scheduler_setup) {
      | ClockVerdict::Accept => Ok(()),
      | ClockVerdict::Refuse => Err(ConfigurationError::new(String::from(
        "unable to create the actor system: it has no monotonic clock; supply one with \
         ShardBoundary::monotonic_time, ClockSetup or SchedulerSetup",
      ))),
    }
  }

  /// Starts the thread of the default scheduler, if the platform has threads and
  /// something to wait on, and the runtime does not leave the time to the caller.
  ///
  /// Pekko makes the scheduler that the settings name, and no other. It renames
  /// the factory for that scheduler (`ActorSystem.scala:1177-1185`).
  fn start_scheduler_thread(
    name: &str,
    scheduler: &Arc<LightArrayRevolverScheduler>,
    platform: &SystemPlatform,
    setup: &ActorSystemSetup,
  ) -> Result<(), ConfigurationError> {
    if platform.scheduler_thread(setup) == SchedulerThreadDecision::LeaveToCaller {
      return Ok(());
    }
    let signals = setup.get::<DispatcherPrerequisites>().map(|prerequisites| prerequisites.signals().as_ref());
    let (threads, release_log) = platform.thread_factory().for_managed_thread(&format!("{name}-scheduler"));
    let threads: Arc<dyn ThreadFactory> = Arc::from(Box::new(threads) as Box<dyn ThreadFactory>);
    match LightArrayRevolverScheduler::start_background(scheduler, threads, signals) {
      | Ok(()) => {
        if let Some(release) = release_log {
          scheduler.set_driver_log_release(release);
        }
        Ok(())
      },
      | Err(refused) => {
        if let Some(release) = release_log {
          release();
        }
        let message = format!("unable to start the thread of the scheduler: {}", refused.cause());
        Err(ConfigurationError::with_thrown(message, ErrorCause::from_payload(Box::new(refused))))
      },
    }
  }

  /// Creates the extensions libraries registered at link time, or
  /// terminates the system and panics with the failure.
  pub(super) fn with_library_extensions(self) -> Self {
    self.try_with_library_extensions(|_| Ok(())).unwrap_or_else(|error| {
      panic!("the library extensions failed to load: {error}");
    })
  }

  /// Creates the extensions libraries registered at link time and runs
  /// `after_library_extensions`, terminating the system on failure and
  /// marking startup initialization complete on success.
  ///
  /// Skips both when the system has been told to end while it started, as
  /// `if (!terminating) loadExtensions()` does (`ActorSystem.scala:1103-1104`).
  /// The caller gets the system, which goes on to end.
  pub(super) fn try_with_library_extensions(
    mut self,
    after_library_extensions: impl FnOnce(&mut Self) -> Result<(), ExtensionError>,
  ) -> Result<Self, ExtensionError> {
    if !self.executor.is_told_to_end() {
      let created = LibraryExtension::load_all_into(&mut self).and_then(|()| after_library_extensions(&mut self));
      if let Err(error) = created {
        self.terminate();
        return Err(error);
      }
      // A hand-driven system has nobody else to start the actors of its extensions,
      // such as `SystemMaterializer`'s `/system/Materializers` guardian.
      Executor::lend(&self.executor, |executor| executor.drain_manual_system_work(MAX_STARTUP_RUNS));
    }
    self.executor.mark_initialized();
    Ok(self)
  }

  /// Creates a running actor system with `setup`, as
  /// [`with_setup`](Self::with_setup) does, that also reports a failing
  /// actor to `catcher`, as
  /// [`with_failure_catcher`](Self::with_failure_catcher) does.
  ///
  /// # Panics
  ///
  /// Panics when the actor system fails to start.
  pub fn with_setup_and_failure_catcher(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
    catcher: Arc<dyn FailureCatcher>,
  ) -> Self {
    Self::require_valid_name(name);
    PreparedBoundary::select(Some(boundary), setup)
      .and_then(|prepared| Self::try_start_on(name, prepared, None, Some(catcher)))
      .unwrap_or_else(|error| panic!("{error}"))
      .with_library_extensions()
  }

  /// Wraps `catcher` so the failures it reports carry the text and the type
  /// name the setup's [`FailureDescriptions`] give their payloads.
  fn described(catcher: Arc<dyn FailureCatcher>, setup: &ActorSystemSetup) -> Arc<dyn FailureCatcher> {
    DescribingCatcher::wrap(catcher, setup.get::<FailureDescriptions>().cloned().unwrap_or_default())
  }

  /// Creates a running actor system that reports a failing actor to `catcher`.
  ///
  /// The catcher is what lets a parent apply a supervisor strategy: the kernel
  /// cannot catch a panic, so it asks the port. A system created with `new`
  /// starts with the catcher its boundary supplies: the standard channel
  /// boundary supplies the platform catcher, so such a system catches a
  /// panic as Pekko does, while a boundary that supplies none lets a panic
  /// out. This entry replaces that starting catcher with `catcher`.
  pub fn with_failure_catcher(name: &str, boundary: Arc<dyn ShardBoundary>, catcher: Arc<dyn FailureCatcher>) -> Self {
    Self::with_setup_and_failure_catcher(name, boundary, ActorSystemSetup::empty(), catcher)
  }

  /// Creates a running actor system with no failure catcher, even when
  /// its boundary supplies one.
  ///
  /// Test support only: a panic of an actor of this system unwinds to the
  /// caller. This constructor disables process exit through
  /// [`FatalErrorSettings`], so the outermost call terminates the system
  /// before the panic reaches the caller.
  ///
  /// # Panics
  ///
  /// Panics when the actor system fails to start.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn without_failure_catcher(name: &str, boundary: Arc<dyn ShardBoundary>) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
    Self::try_start_on(name, PreparedBoundary::new(boundary, setup), None, None)
      .unwrap_or_else(|error| panic!("{error}"))
      .with_library_extensions()
  }

  /// Creates a running actor system whose dead letter publications run
  /// through `trampoline` instead of the kernel's own trampoline.
  pub fn with_dead_letter_trampoline(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    trampoline: Arc<dyn DeadLetterTrampoline>,
  ) -> Self {
    let system = Self::start(name, Some(boundary), ActorSystemSetup::empty(), None);
    system.set_dead_letter_trampoline(trampoline);
    system.with_library_extensions()
  }

  fn require_valid_name(name: &str) {
    if let Err(error) = InvalidActorSystemNameError::check(name) {
      panic!("{error}");
    }
  }

  fn root_path(protocol: ActorProtocol, name: &str) -> ActorPath {
    let root = RootActorPath::new(Address::new(protocol.as_str(), name));
    ActorPath::from_root(root)
  }
}

/// Closes a scheduler created during startup if construction fails or unwinds
/// before [`ActorSystem`] takes ownership (`ActorSystem.scala:1007-1011`).
struct StopSchedulerOnUnwind {
  scheduler: Option<Arc<SystemScheduler>>,
}

impl StopSchedulerOnUnwind {
  fn new(scheduler: Arc<SystemScheduler>) -> Self {
    Self { scheduler: Some(scheduler) }
  }

  fn disarm(&mut self) {
    self.scheduler = None;
  }
}

impl Drop for StopSchedulerOnUnwind {
  fn drop(&mut self) {
    if let Some(scheduler) = self.scheduler.take() {
      // The failure of the startup goes on, as with `Try(stopScheduler())` (`ActorSystem.scala:1009`).
      scheduler.close().unwrap_or_default();
    }
  }
}
