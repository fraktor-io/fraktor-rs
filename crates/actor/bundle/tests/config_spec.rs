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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/config/ConfigSpec.scala`
//!
//! The port has no HOCON layer for an actor system. Typed setups stand for `reference.conf`, so each
//! default is read from the setup that holds it, or seen on a system without a setup. A class name is
//! compared by the type or the variant that stands for the class.
//!
//! These assertions have no counterpart, as the owner approved on 2026-12-30:
//!
//! - `pekko.version` and `ConfigVersion` (`ConfigSpec.scala:42-43`): the check that the configuration on
//!   the class path belongs to the classes. A crate has its defaults compiled in.
//! - `pekko.daemonic` and `Daemonicity` (`:45, 57-58`): whether a thread keeps the JVM alive (#2399).
//! - `pekko.fail-mixed-versions` and `FailMixedVersions` (`:64-65`): the check for jars of several
//!   versions on the class path. Cargo resolves the crates of a build together.
//!
//! The case "not be amended when pekko-slf4j is not in classpath" (`:196-204`) is excluded, approved on
//! the same day: a logger that is missing is an error of the compiler in Rust, not of a running system.
//!
//! `no-serialization-verification-needed-class-prefix` has `fraktor_` beside `org.apache.pekko.`,
//! because the types of the port have the names of its crates (#67).

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{ChannelBoundary, StdRuntimeSetup};
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinConfig, ThreadPoolConfig};
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::{
  DebugSettings, FatalErrorSettings, LoggingSettings, SchedulerSettings, ShutdownHooksSettings, UnstartedPushTimeout,
};
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::deploy::DeploymentSection;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::logging::filter::{DefaultLoggingFilter, LoggingFilter};
use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherKind, Dispatchers, DEFAULT_DISPATCHER_ID, DEFAULT_SHUTDOWN_TIMEOUT,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::serialization::{
  SerializationErrorKind, SerializationExtension, SerializationSettings, SerializerId,
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize, TaskPeekingMode, TaskQueueType};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const THREE: NonZeroUsize = NonZeroUsize::MIN.saturating_add(2);

fn hung() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

fn system_with(setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup("ConfigSpec", Arc::new(ChannelBoundary::new()), setup)
}

/// Notes each number it gets, with its own name.
struct Noting(&'static str, mpsc::Sender<(&'static str, u32)>);

impl Actor for Noting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(number) = message.downcast_ref::<u32>() {
      match self.1.send((self.0, *number)) {
        | Ok(()) | Err(_) => {},
      }
    }
    Ok(())
  }
}

/// Keeps its thread from the first message on until the gate opens or goes.
struct Keeping(Arc<Mutex<Option<mpsc::Receiver<()>>>>, mpsc::Sender<()>);

impl Actor for Keeping {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let gate = self.0.lock().unwrap().take();
    match self.1.send(()) {
      | Ok(()) | Err(_) => {},
    }
    if let Some(gate) = gate {
      match gate.recv() {
        | Ok(()) | Err(_) => {},
      }
    }
    Ok(())
  }
}

fn keeping() -> (Props, mpsc::Sender<()>, mpsc::Receiver<()>) {
  let (open, gate) = mpsc::channel();
  let (taken, takes) = mpsc::channel();
  let gate = Arc::new(Mutex::new(Some(gate)));
  (Props::new(move || Keeping(Arc::clone(&gate), taken.clone())), open, takes)
}

// The default configuration file (i.e. reference.conf): contain all configuration properties for
// pekko-actor that are used in code with their correct defaults
#[test]
fn the_defaults_contain_all_properties_that_are_used_in_code() {
  assert_serialization_and_scheduler();
  assert_shutdown_and_routing();
  assert_loggers_and_dead_letters();
  assert_default_dispatcher();
  assert_executors();
  assert_debug();
  assert_default_mailbox();
}

/// `ConfigSpec.scala:47-55, 104-105`.
fn assert_serialization_and_scheduler() {
  let serialization = SerializationSettings::default();
  assert!(!serialization.serialize_messages());
  assert_eq!(serialization.no_verification_prefixes(), ["org.apache.pekko.", "fraktor_"]);

  let scheduler = SchedulerSettings::defaults();
  assert_eq!(scheduler.ticks_per_wheel(), 512);
  assert_eq!(scheduler.tick_duration(), Duration::from_millis(10));
  assert!(scheduler.error_on_tick_duration_verification_failed());

  let system = system_with(ActorSystemSetup::empty());
  // The wheel of 10 milliseconds is the scheduler of a system without a setup.
  assert_eq!(system.scheduler().max_frequency(), 100.0);
  // allow-java-serialization = off
  let serialization = system.extension(&SerializationExtension).expect("the extension is there");
  let refused = serialization.deserialize(&[0xac, 0xed, 0x00, 0x05], SerializerId::JAVA, "").unwrap_err();
  assert_eq!(refused.kind(), SerializationErrorKind::JavaSerializationDisabled);
}

/// `ConfigSpec.scala:60-62, 67-71, 97-101`.
fn assert_shutdown_and_routing() {
  assert!(FatalErrorSettings::defaults().exit_on_fatal_error());
  assert!(ShutdownHooksSettings::defaults().jvm_shutdown_hooks());
  assert_eq!(DeploymentSection::default().virtual_nodes_factor.given(), Some(&10));
  assert_eq!(UnstartedPushTimeout::defaults().duration(), Duration::from_secs(10));
  let shutdown = CoordinatedShutdownSettings::defaults();
  assert!(shutdown.terminate_actor_system(None));
  assert!(shutdown.run_by_actor_system_terminate());
}

/// `ConfigSpec.scala:73-95`.
fn assert_loggers_and_dead_letters() {
  let loggers = LoggersSetup::defaults();
  assert_eq!(loggers.loggers().len(), 1);
  assert_eq!(loggers.loggers()[0].name(), LoggerSpec::default_logger().name());
  assert_eq!(LoggingSettings::defaults().logger_startup_timeout(), Duration::from_secs(5));
  assert_default_logging_filter(&system_with(ActorSystemSetup::empty()));

  let dead_letters = DeadLetterSettings::defaults();
  assert!(matches!(dead_letters.limit(), DeadLetterLogLimit::Count(count) if count.get() == 10));
  assert!(!dead_letters.log_during_shutdown());
  assert_eq!(dead_letters.suspend_duration(), Some(Duration::from_secs(5 * 60)));
}

/// The filter of `system` answers as a `DefaultLoggingFilter` does at each level.
fn assert_default_logging_filter(system: &ActorSystem) {
  let stream = system.event_stream();
  let (filter, default) = (stream.logging_filter(), DefaultLoggingFilter::new(&stream));
  let answers = |filter: &dyn LoggingFilter| {
    [
      filter.is_error_enabled(None, "source"),
      filter.is_warning_enabled(None, "source"),
      filter.is_info_enabled(None, "source"),
      filter.is_debug_enabled(None, "source"),
    ]
  };
  for asked in [LogLevel::Off, LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug] {
    stream.set_log_level(asked);
    assert_eq!(answers(filter.as_ref()), answers(&default), "{asked:?}");
  }
}

/// `ConfigSpec.scala:113-120`. The kind `Default` stands for the type `Dispatcher` with the `default-executor`.
fn assert_default_dispatcher() {
  assert_eq!(Dispatchers::with_defaults().kind_of(DEFAULT_DISPATCHER_ID), Some(DispatcherKind::Default));
  assert_eq!(DEFAULT_SHUTDOWN_TIMEOUT, Duration::from_secs(1));
  assert_throughput();
  assert_teamwork();
}

/// `throughput = 5` and `throughput-deadline-time = 0ms`: on one thread, two actors take turns of five
/// messages.
fn assert_throughput() {
  let one_thread =
    ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(FixedPoolSize::Threads(1));
  let dispatchers = Dispatchers::with_defaults().with_executor_settings(DEFAULT_DISPATCHER_ID, one_thread);
  let setup = ActorSystemSetup::empty().with_setup(StdRuntimeSetup).with_setup(dispatchers);
  let mut system = ActorSystem::create_with_setup("ConfigSpecThroughput", setup).expect("the system starts");
  let (note, notes) = mpsc::channel();
  let actors = ["first", "second"].map(|name| {
    let note = note.clone();
    system.actor_of(Props::new(move || Noting(name, note.clone())))
  });
  for actor in &actors {
    actor.tell(0_u32, system.dead_letters());
  }
  for _ in 0..actors.len() {
    notes.recv_timeout(hung()).expect("both actors have started on the dispatcher");
  }
  let (props, open, takes) = keeping();
  let keeping = system.actor_of(props);
  keeping.tell("keep the thread", system.dead_letters());
  takes.recv_timeout(hung()).expect("the one thread is taken");
  for actor in &actors {
    for number in 1..=10_u32 {
      actor.tell(number, system.dead_letters());
    }
  }
  open.send(()).expect("the actor waits");
  let turns: Vec<_> = (0..20).map(|_| notes.recv_timeout(hung()).expect("each number is noted").0).collect();
  for turn in turns.chunks(5) {
    assert!(turn.iter().all(|name| name == &turn[0]), "{turns:?}");
  }
  assert_ne!(turns[0], turns[5], "{turns:?}");
}

/// `attempt-teamwork = on`: an idle routee takes the message of a busy one.
fn assert_teamwork() {
  let setup = ActorSystemSetup::empty().with_setup(StdRuntimeSetup);
  let mut system = ActorSystem::create_with_setup("ConfigSpecTeamwork", setup).expect("the system starts");
  let (props, open, takes) = keeping();
  let pool = system.actor_of(props.with_router(RouterConfig::new(PoolKind::Balancing, 2)));
  pool.tell("keep one routee busy", system.dead_letters());
  takes.recv_timeout(hung()).expect("a routee takes the first message");
  pool.tell("work", system.dead_letters());
  takes.recv_timeout(hung()).expect("the idle routee takes the second one");
  open.send(()).expect("the busy routee waits");
}

/// `ConfigSpec.scala:122-152`.
fn assert_executors() {
  // executor = default-executor, whose fallback is the fork-join-executor
  for executor in [ExecutorKind::Default, ExecutorKind::ForkJoin] {
    let mut bounds = None;
    let settings = ExecutorSettings::empty().with_executor(executor);
    let parallelism = settings.resolve_parallelism(|min, factor, max| {
      bounds = Some((min, factor, max));
      1
    });
    assert_eq!(parallelism, Some(NonZeroUsize::MIN));
    assert_eq!(bounds, Some((8, 1.0, 64)), "{executor:?}");
  }
  let fork_join = ForkJoinConfig::new(THREE);
  assert_eq!(fork_join, fork_join.with_task_peeking_mode(TaskPeekingMode::Fifo));

  let thread_pool = ThreadPoolConfig::new(3);
  let spelled_out = thread_pool
    .with_keep_alive_time(Duration::from_secs(60))
    .with_task_queue_size(None)
    .with_task_queue_type(TaskQueueType::Linked)
    .with_allow_core_timeout(true);
  assert_eq!(thread_pool, spelled_out);
  // fixed-pool-size = off, so the factors count
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool);
  let mut factors = Vec::new();
  let core = settings.resolve_core_pool_size(|_, factor, _| {
    factors.push(factor);
    1
  });
  let max = settings.resolve_max_pool_size(|_, factor, _| {
    factors.push(factor);
    1
  });
  assert_eq!((core, max), (Some(1), Some(1)));
  assert_eq!(factors, [3.0, 3.0]);
}

/// `ConfigSpec.scala:154-176`.
fn assert_debug() {
  let debug = DebugSettings::defaults();
  assert_eq!(debug, DebugSettings::default());
  assert!(!debug.receive());
  assert!(!debug.autoreceive());
  assert!(!debug.lifecycle());
  assert!(!debug.fsm());
  assert!(!debug.event_stream());
  assert!(!debug.unhandled());
  assert!(!debug.router_misconfiguration());
}

/// `ConfigSpec.scala:178-186`.
fn assert_default_mailbox() {
  assert_eq!(PushTimeout::DEFAULT, PushTimeout::from_duration(Duration::from_secs(10)));
  // A bounded mailbox that names no capacity keeps 1000 messages, and the default one is unbounded.
  for (mailbox, received) in [(Some("bounded"), 1000), (None, 1500)] {
    let mut settings = DispatchSettings::new();
    settings
      .define_mailbox("bounded", MailboxDefinition::new(None, None).with_push_timeout(PushTimeout::ZERO))
      .set_mailbox_kind("bounded", MailboxKind::Bounded);
    let mut system = system_with(ActorSystemSetup::empty().with_setup(settings));
    let (note, notes) = mpsc::channel();
    let props = Props::new(move || Noting("only", note.clone()));
    let actor = system.actor_of(mailbox.map_or(props.clone(), |mailbox| props.with_mailbox(mailbox)));
    system.run_until_idle();
    for number in 0..1500_u32 {
      actor.tell(number, system.dead_letters());
    }
    system.run_until_idle();
    assert_eq!(notes.try_iter().count(), received, "{mailbox:?}");
  }
}

// SLF4J Settings: not be amended for default reference in pekko-actor
#[test]
fn a_system_without_a_logging_setup_has_the_default_logger_and_filter_only() {
  let system = system_with(ActorSystemSetup::empty());
  // A path without an actor gives another reference each time.
  let has = |name: &str| {
    let path = ActorPath::from_string(&format!("fraktor://ConfigSpec/system/{name}")).expect("a valid path");
    system.resolve_actor_ref(&path) == system.resolve_actor_ref(&path)
  };
  assert!(has("log1-DefaultLogger"));
  for other in ["log1-TracingLogger", "log2-DefaultLogger", "log2-TracingLogger"] {
    assert!(!has(other), "{other}");
  }
  assert_eq!(LoggersSetup::default().loggers().len(), 1);
  assert_default_logging_filter(&system);
}
