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

//! The log lines that the kernel writes, and who was asked before each of them.
//!
//! Every line is written by the part of the kernel that owns it, in an actor system of its own that the test
//! drives. The system has a [`LoggingFilter`] of the user, and the level of its event stream is set apart from it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{
      configuration::{DebugSettings, LoggingSettings, SchedulerSettings},
      coordinated_shutdown::settings::CoordinatedShutdownSettings,
      ActorSystem,
    },
    dispatch_settings::DispatchSettings,
    logging::{
      filter::{LoggingFilter, LoggingFilterSetup},
      ActorLogClass, Debug, Error, Info, LogEvent, LogLevel, Warning,
    },
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use serde::Deserialize;

use super::log_line_scenes::{shutdown_settings, write_line};

pub const SYSTEM: &str = "KernelLog";
const TICK: Duration = Duration::from_millis(10);

/// A line that the kernel writes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub enum Line {
  FsmUnhandled,
  FsmFailed,
  FsmProcessing,
  FsmTimerSet,
  FsmTimerCancelled,
  FsmTransition,
  SelectorRefusal,
  TcpBindFailed,
  TcpBound,
  TcpNoPlace,
  TcpAcceptFailed,
  UdpBindFailed,
  UdpBound,
  TimerRemoved,
  TimerOfOldInstance,
  TimerOfOldGeneration,
  ShutdownRuns,
  ShutdownPhaseDisabled,
  ShutdownTaskFailed,
  ShutdownTaskThrew,
  ShutdownPhaseTimedOut,
  Configuration,
  UnknownSupervisor,
  UserLogged,
  PathResolved,
  GuardianFailed,
  RootFailed,
  CellFailed,
  DispatcherFailed,
  ReceiveLogged,
  DeadLetterLogged,
}

/// How a line is written: what the user's filter answers, the level of the event stream, and whether the
/// system has ended and so has stopped its default loggers.
#[derive(Clone, Copy, Debug)]
pub struct Conditions {
  pub user_allows: bool,
  pub stream_level: LogLevel,
  pub loggers_stopped: bool,
}

/// The source that a line has.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub enum Source {
  #[serde(rename = "TheActor")]
  Actor,
  #[serde(rename = "TheTcpSelector")]
  TcpSelector,
  #[serde(rename = "TheTcpListener")]
  TcpListener,
  #[serde(rename = "TheUdpListener")]
  UdpListener,
  #[serde(rename = "TheTimers")]
  Timers,
  #[serde(rename = "TheShutdown")]
  Shutdown,
  #[serde(rename = "TheSystem")]
  System,
  #[serde(rename = "TheApplication")]
  Application,
  #[serde(rename = "TheProvider")]
  Provider,
  #[serde(rename = "TheDeserialization")]
  Deserialization,
  #[serde(rename = "TheDispatcher")]
  Dispatcher,
}

impl Source {
  pub const fn text(self) -> &'static str {
    match self {
      | Self::Actor => "fraktor://KernelLog/user/$a",
      | Self::TcpSelector => "fraktor://KernelLog/system/IO-TCP/selectors/$a",
      | Self::TcpListener => "fraktor://KernelLog/system/IO-TCP/selectors/$a/0",
      | Self::UdpListener => "fraktor://KernelLog/system/IO-UDP-FF/selectors/$a/0",
      | Self::Timers => "TimerScheduler(fraktor://KernelLog)",
      | Self::Shutdown => "CoordinatedShutdown(fraktor://KernelLog)",
      | Self::System => "org.apache.pekko.actor.ActorSystemImpl(KernelLog)",
      | Self::Application => "Application(fraktor://KernelLog)",
      | Self::Provider => "LocalActorRefProvider",
      | Self::Deserialization => "org.apache.pekko.actor.LocalActorRefProvider.Deserialization",
      | Self::Dispatcher => "org.apache.pekko.dispatch.Dispatcher",
    }
  }
}

/// A line with its level and its source.
pub type Profile = (Line, LogLevel, Source);

/// The lines that `Logging(system, ..)`, `ActorLogging.log` or `system.log` writes, with their levels and sources.
pub const OF_THE_SYSTEM: [Profile; 24] = [
  (Line::FsmUnhandled, LogLevel::Warning, Source::Actor),
  (Line::FsmFailed, LogLevel::Error, Source::Actor),
  (Line::FsmProcessing, LogLevel::Debug, Source::Actor),
  (Line::FsmTimerSet, LogLevel::Debug, Source::Actor),
  (Line::FsmTimerCancelled, LogLevel::Debug, Source::Actor),
  (Line::FsmTransition, LogLevel::Debug, Source::Actor),
  (Line::SelectorRefusal, LogLevel::Warning, Source::TcpSelector),
  (Line::TcpBindFailed, LogLevel::Error, Source::TcpListener),
  (Line::TcpBound, LogLevel::Debug, Source::TcpListener),
  (Line::TcpNoPlace, LogLevel::Warning, Source::TcpListener),
  (Line::TcpAcceptFailed, LogLevel::Error, Source::TcpListener),
  (Line::UdpBindFailed, LogLevel::Error, Source::UdpListener),
  (Line::UdpBound, LogLevel::Debug, Source::UdpListener),
  (Line::TimerRemoved, LogLevel::Debug, Source::Timers),
  (Line::TimerOfOldInstance, LogLevel::Debug, Source::Timers),
  (Line::TimerOfOldGeneration, LogLevel::Debug, Source::Timers),
  (Line::ShutdownRuns, LogLevel::Info, Source::Shutdown),
  (Line::ShutdownPhaseDisabled, LogLevel::Info, Source::Shutdown),
  (Line::ShutdownTaskFailed, LogLevel::Warning, Source::Shutdown),
  (Line::ShutdownTaskThrew, LogLevel::Warning, Source::Shutdown),
  (Line::ShutdownPhaseTimedOut, LogLevel::Warning, Source::Shutdown),
  (Line::Configuration, LogLevel::Info, Source::System),
  (Line::UnknownSupervisor, LogLevel::Error, Source::System),
  (Line::UserLogged, LogLevel::Info, Source::Application),
];

/// The lines that wait for the level of the event stream alone.
pub const OF_THE_STREAM: [Profile; 4] = [
  (Line::PathResolved, LogLevel::Debug, Source::Deserialization),
  (Line::GuardianFailed, LogLevel::Error, Source::Provider),
  (Line::RootFailed, LogLevel::Error, Source::Provider),
  (Line::ReceiveLogged, LogLevel::Debug, Source::Actor),
];

/// The lines that are published straight to the event stream.
pub const STRAIGHT: [Profile; 3] = [
  (Line::CellFailed, LogLevel::Error, Source::Actor),
  (Line::DispatcherFailed, LogLevel::Error, Source::Dispatcher),
  (Line::DeadLetterLogged, LogLevel::Info, Source::Actor),
];

/// The lines that the system can write after its end.
pub const LATE: [Profile; 3] = [
  (Line::ShutdownRuns, LogLevel::Info, Source::Shutdown),
  (Line::Configuration, LogLevel::Info, Source::System),
  (Line::UserLogged, LogLevel::Info, Source::Application),
];

/// Tells of a question or an event.
pub fn entry(level: LogLevel, source: &str) -> String {
  format!("{level:?} from {source}")
}

/// What came of a line: each question to the user's filter at its level, and each event with its text. Both are
/// told as [`entry`] does.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Written {
  pub asked: Vec<String>,
  pub published: Vec<String>,
}

/// How a scene finds the line that it has written.
pub struct Expected {
  pub level: LogLevel,
  /// The start of the text.
  pub text: &'static str,
  /// The source of another line of the same level that comes with this one.
  pub neighbour: Option<&'static str>,
}

#[derive(Default)]
struct Notes {
  is_open: bool,
  asked: Vec<(LogLevel, String)>,
  published: Vec<(LogLevel, String, String)>,
}

/// The user's filter, which answers every question alike, and the notes of the events.
///
/// It takes notes only between [`open`](Self::open) and [`close`](Self::close).
pub struct Recorder {
  allows: bool,
  notes: Mutex<Notes>,
}

impl Recorder {
  fn notes(&self) -> MutexGuard<'_, Notes> {
    self.notes.lock().expect("no test panics with the notes")
  }

  pub fn open(&self) {
    self.notes().is_open = true;
  }

  pub fn close(&self) {
    self.notes().is_open = false;
  }

  fn answer(&self, level: LogLevel, source: &str) -> bool {
    let mut notes = self.notes();
    if notes.is_open {
      notes.asked.push((level, source.to_string()));
    }
    self.allows
  }

  fn published(&self, message: &Message) {
    let error = message.downcast_ref::<Error>().map(|event| event as &dyn LogEvent);
    let warning = message.downcast_ref::<Warning>().map(|event| event as &dyn LogEvent);
    let info = message.downcast_ref::<Info>().map(|event| event as &dyn LogEvent);
    let debug = message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent);
    let Some(event) = error.or(warning).or(info).or(debug) else {
      return;
    };
    let text = event.message().unwrap_or_default().to_string();
    let mut notes = self.notes();
    if notes.is_open {
      notes.published.push((event.level(), event.log_source().to_string(), text));
    }
  }

  fn written(&self, expected: &Expected) -> Written {
    let notes = self.notes();
    let asked = notes
      .asked
      .iter()
      .filter(|(level, source)| *level == expected.level && expected.neighbour != Some(source.as_str()))
      .map(|(level, source)| entry(*level, source));
    let published = notes
      .published
      .iter()
      .filter(|(_, _, text)| text.starts_with(expected.text))
      .map(|(level, source, _)| entry(*level, source));
    Written { asked: asked.collect(), published: published.collect() }
  }
}

/// The handle of the recorder that the system gets.
struct UserFilter(Arc<Recorder>);

impl LoggingFilter for UserFilter {
  fn is_error_enabled(&self, _: Option<ActorLogClass>, source: &str) -> bool {
    self.0.answer(LogLevel::Error, source)
  }

  fn is_warning_enabled(&self, _: Option<ActorLogClass>, source: &str) -> bool {
    self.0.answer(LogLevel::Warning, source)
  }

  fn is_info_enabled(&self, _: Option<ActorLogClass>, source: &str) -> bool {
    self.0.answer(LogLevel::Info, source)
  }

  fn is_debug_enabled(&self, _: Option<ActorLogClass>, source: &str) -> bool {
    self.0.answer(LogLevel::Debug, source)
  }
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Acquire))
  }
}

/// The actor system that writes one line.
pub struct World {
  pub system: ActorSystem,
  pub recorder: Arc<Recorder>,
  clock: Arc<ManualClock>,
  /// Has the subscribers, which so outlive the other system.
  observer: ActorSystem,
}

impl World {
  fn new(line: Line, conditions: Conditions) -> Self {
    let recorder = Arc::new(Recorder { allows: conditions.user_allows, notes: Mutex::default() });
    let clock = Arc::new(ManualClock::default());
    let mut dispatch = DispatchSettings::new();
    dispatch.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let filter = Arc::clone(&recorder);
    let shutdown = CoordinatedShutdownSettings::try_from(shutdown_settings(line)).expect("the phases are valid");
    let quiet = LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off);
    let setup = ActorSystemSetup::empty()
      .with_setup(LoggingFilterSetup::new(move |_| Arc::new(UserFilter(Arc::clone(&filter)))))
      .with_setup(quiet.with_log_level(conditions.stream_level))
      .with_setup(DebugSettings::defaults().with_fsm(true).with_receive(true))
      .with_setup(dispatch)
      .with_setup(shutdown)
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = ActorSystem::with_setup_and_failure_catcher(SYSTEM, boundary, setup, Arc::new(UnwindCatcher));
    let mut observer = ActorSystem::new("Observer", Arc::new(ChannelBoundary::new()));
    let notes = Arc::clone(&recorder);
    let subscriber = observer.function_ref("lines", move |_, message| notes.published(&message));
    assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<dyn LogEvent>()));
    system.run_until_idle();
    Self { system, recorder, clock, observer }
  }

  /// Moves the clock, and runs what the scheduler has due after each tick.
  pub fn pass(&mut self, time: Duration) {
    let mut passed = Duration::ZERO;
    while passed < time {
      passed += TICK;
      self.clock.0.fetch_add(u64::try_from(TICK.as_nanos()).expect("a tick is short"), Ordering::AcqRel);
      while matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {}
    }
    self.system.run_until_idle();
  }

  /// Ends the system, which stops its default loggers.
  pub fn end(&mut self) {
    let ended = self.system.terminate();
    self.system.run_until_idle();
    assert!(ended.is_completed(), "the system has ended");
  }
}

/// Has the kernel write `line` once, and returns what came of it.
pub fn write(line: Line, conditions: Conditions) -> Written {
  let mut world = World::new(line, conditions);
  let expected = write_line(&mut world, line, conditions.loggers_stopped);
  world.recorder.close();
  world.recorder.written(&expected)
}

/// Has the kernel write `line` to a subscriber that panics at it. Returns the errors that come of it.
pub fn write_to_a_failing_subscriber(line: Line) -> Vec<String> {
  let conditions = Conditions { user_allows: true, stream_level: LogLevel::Debug, loggers_stopped: false };
  let mut world = World::new(line, conditions);
  let failing = world.observer.function_ref("failing", |_, message| {
    let event = message.downcast_ref::<Debug>().and_then(LogEvent::message);
    assert!(!event.is_some_and(|text| text.starts_with("Received timer")), "the subscriber fails");
  });
  assert!(world.system.event_stream().subscribe(Some(failing), EventClass::of::<Debug>()));
  write_line(&mut world, line, conditions.loggers_stopped);
  let notes = world.recorder.notes();
  let errors = notes.published.iter().filter(|(level, ..)| *level == LogLevel::Error);
  errors.map(|(level, source, text)| format!("{}: {text}", entry(*level, source))).collect()
}
