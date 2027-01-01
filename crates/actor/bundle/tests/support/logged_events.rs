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

//! Publishers and a logger that are done with log events whose values panic as they are dropped (#3927).

use std::any::{Any, TypeId};
use std::fmt;
use std::panic::panic_any;
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::StdRuntimeSetup;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::FatalErrorSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{MailboxRequirement, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::logging::{
  Error, EventSink, InitializeLogger, LogClass, LogEvent, LogLevel, LogPublisher, LoggerInitialized, LoggerSpec,
  LoggersSetup, Mdc, MdcValue,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

/// How long the test waits for the system.
const LIMIT: Duration = Duration::from_secs(10);
/// The dispatcher of a logger that has a thread of its own.
const LOGGER_THREAD: &str = "logger-thread";
/// The part of the source of an event that names the logger.
const LOGGER_PATH: &str = "/system/log";

/// Who listens to the log events, which decides who holds an event last.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Logging {
  /// No logger. The publisher holds the event last.
  NoLogger,
  /// A logger that runs inside the call of the publisher, who holds the event last.
  OnCaller,
  /// A logger on a thread of its own, which goes on once the publisher has let go of the event.
  OnThread,
}

/// Who publishes the event.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Publisher {
  /// The cell of an actor whose `post_stop` has failed.
  Cell,
  /// The default dispatcher, for a task that has panicked.
  Dispatcher,
  /// The log of an actor, in its `receive`.
  Log,
}

/// The value of a user in the event, whose drop panics.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Value {
  /// A cause that panics with a text.
  Frail,
  /// A cause that panics with a value that panics with another one of its kind, without end.
  Endless,
  /// A value in the MDC that panics with a text.
  InContext,
}

/// The actor that the last `Error` about a drop names.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Source {
  Nobody,
  OfLogger,
  OfPublisher,
}

#[derive(Default)]
struct Journal {
  entries: Mutex<Vec<&'static str>>,
  changed: Condvar,
}

impl Journal {
  fn note(&self, entry: &'static str) {
    self.entries.lock().expect("no panic holds the journal").push(entry);
    self.changed.notify_all();
  }

  fn count(&self, entry: &str) -> usize {
    self.entries.lock().expect("no panic holds the journal").iter().filter(|noted| **noted == entry).count()
  }

  fn wait_for(&self, entry: &str, times: usize) {
    let entries = self.entries.lock().expect("no panic holds the journal");
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let is_missing = |entries: &mut Vec<&str>| entries.iter().filter(|noted| **noted == entry).count() < times;
    let (entries, waited) = self.changed.wait_timeout_while(entries, limit, is_missing).expect("wait for the system");
    let last = entries.len().saturating_sub(20);
    assert!(!waited.timed_out(), "`{entry}` did not happen {times} times; at last {:?}", &entries[last..]);
  }

  /// Runs `act`, and waits until `entry` is noted once more.
  fn wait_behind(&self, entry: &str, act: impl FnOnce()) {
    let times = self.count(entry) + 1;
    act();
    self.wait_for(entry, times);
  }
}

/// Tells an `Error` about a drop from the event that holds the value.
fn tells_of_a_drop(event: &dyn LogEvent) -> bool {
  event.cause_type_id() != Some(TypeId::of::<Fault>()) && event.mdc().is_empty()
}

/// Notes each `Error` that tells of a drop, and each one that holds a value.
impl EventSink for Journal {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() != LogLevel::Error {
      return;
    }
    self.note(match (tells_of_a_drop(event), event.log_source().contains(LOGGER_PATH)) {
      | (true, true) => "error of the logger",
      | (true, false) => "error of a publisher",
      | (false, _) => "printed",
    });
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

const DROP_PANIC: &str = "expected panic of the drop of a cause";

/// The error of a user. Its drop panics, whoever drops it.
struct Fault {
  value: Value,
  journal: Arc<Journal>,
}

impl Drop for Fault {
  fn drop(&mut self) {
    self.journal.note("dropped");
    match self.value {
      | Value::Frail | Value::InContext => panic!("{DROP_PANIC}"),
      | Value::Endless => panic_any(Endless),
    }
  }
}

impl fmt::Debug for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the error of a user")
  }
}

impl fmt::Display for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

/// Leaves another value of its kind behind each time it is dropped.
struct Endless;

impl Drop for Endless {
  fn drop(&mut self) {
    panic_any(Self);
  }
}

/// Lets the speaker log a fault.
struct Speak(Mutex<Option<Fault>>);
/// Lets the logger stop once it is told to go on, with the events that have come meanwhile.
struct Leave;
struct Ping;

/// The logger. It keeps each event with a fault until its publisher has let go of it.
struct Recorder {
  journal: Arc<Journal>,
  hand_over: Sender<ActorRef>,
  waits: bool,
}

impl Actor for Recorder {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Logger))
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      // The answer lets the start of the system return, so the test gets the logger first.
      self.hand_over.send(context.self_ref()).expect("the test waits for the logger");
      context.tell(&context.sender(), LoggerInitialized);
    } else if message.is::<Leave>() {
      self.journal.note("leaving");
      self.journal.wait_for("gone on", 1);
      let myself = context.self_ref();
      context.stop(&myself);
    } else if message.is::<Ping>() {
      self.journal.note("logger answered");
    } else if message.downcast_ref::<Error>().is_some_and(|event| !tells_of_a_drop(event)) {
      self.journal.note("logged");
      if self.waits {
        self.journal.wait_for("released", self.journal.count("logged"));
      }
    }
    Ok(())
  }
}

/// An actor whose `post_stop` fails with a fault.
struct Leaf(Option<Fault>);

impl Actor for Leaf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    Err(ActorError::custom(self.0.take().expect("one stop")))
  }
}

/// An actor that logs faults.
struct Speaker(Arc<Journal>);

impl Actor for Speaker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Speak(fault)) = message.downcast_ref::<Speak>() {
      let fault = fault.lock().expect("one reader").take().expect("one message");
      let stream = context.event_stream().expect("the system runs");
      let mut log = LogPublisher::new(&stream, "speaker", LogClass::ACTOR);
      if fault.value == Value::InContext {
        log.set_mdc(Some(&Mdc::from([(String::from("fault"), MdcValue::opaque(fault))])));
        log.log::<&str>(LogLevel::Error, "a fault", &[]);
      } else {
        log.error::<_, &str>(Arc::new(fault), "a fault", &[]);
      }
    } else {
      self.0.note("speaker answered");
    }
    Ok(())
  }
}

/// A system with a logger, or without one. Every actor but the logger shares one thread.
pub(crate) struct LogEvents {
  system: ActorSystem,
  logging: Logging,
  logger: Option<ActorRef>,
  speaker: ActorRef,
  printed: usize,
  journal: Arc<Journal>,
}

impl LogEvents {
  /// Starts the system. `fatal_errors` tells whether a panic that nobody catches ends the process.
  /// `/user` resumes who fails.
  pub(crate) fn start(logging: Logging, fatal_errors: FatalErrorSettings) -> Self {
    let journal = Arc::new(Journal::default());
    let one_thread =
      ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(FixedPoolSize::Threads(1));
    let calling =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let dispatchers = Dispatchers::with_defaults()
      .with_executor_settings(DEFAULT_DISPATCHER_ID, one_thread)
      .with_executor_settings(LOGGER_THREAD, one_thread)
      .with_config_if_absent(calling);
    let (hand_over, logger) = channel();
    let recorder = {
      let (journal, waits) = (Arc::clone(&journal), logging == Logging::OnThread);
      Props::new(move || Recorder { journal: Arc::clone(&journal), hand_over: hand_over.clone(), waits })
    };
    let loggers = LoggersSetup::defaults()
      .with_loggers(if logging == Logging::NoLogger { Vec::new() } else { vec![LoggerSpec::new("Recorder", recorder)] })
      .with_loggers_dispatcher(if logging == Logging::OnThread { LOGGER_THREAD } else { CALLING_THREAD_DISPATCHER_ID });
    let decided = Arc::clone(&journal);
    let strategy = move || {
      let decided = Arc::clone(&decided);
      SupervisorStrategy::one_for_one(3)
        .with_decider(move |_, _| {
          decided.note("decided");
          Directive::Resume
        })
        .with_logging_enabled(false)
    };
    let setup = ActorSystemSetup::empty()
      .with_setup(StdRuntimeSetup)
      .with_setup(dispatchers)
      .with_setup(loggers)
      .with_setup(fatal_errors)
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(GuardianSupervisorStrategy::new(strategy));
    let mut system = ActorSystem::create_with_setup("LogEvents", setup).expect("the system starts");
    system.set_event_sink(Arc::clone(&journal) as Arc<dyn EventSink>);
    let speaker = {
      let journal = Arc::clone(&journal);
      system.actor_of(Props::new(move || Speaker(Arc::clone(&journal))))
    };
    let logger = (logging != Logging::NoLogger).then(|| {
      logger.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the system waits for its logger")
    });
    Self { system, logging, logger, speaker, printed: 0, journal }
  }

  /// Lets `publisher` log one fault, and waits until the fault is gone.
  pub(crate) fn log(&mut self, publisher: Publisher, value: Value) {
    let (dropped, logged) = (self.dropped() + 1, self.logged() + 1);
    self.publish(publisher, value);
    if self.logging == Logging::OnThread && self.logger.is_some() {
      self.journal.wait_for("logged", logged);
      self.run_behind_the_publisher("released");
    }
    self.journal.wait_for("dropped", dropped);
    self.settle();
  }

  /// Stops the logger with two events left in its mailbox, and waits until their faults are gone.
  pub(crate) fn end_logger(&mut self, publisher: Publisher, value: Value) {
    let logger = self.logger.clone().expect("a logger that has not left");
    self.journal.wait_behind("leaving", || logger.tell(Leave, logger.no_sender()));
    for _ in 0..2 {
      let printed = self.journal.count("printed");
      self.publish(publisher, value);
      if publisher == Publisher::Log {
        // `/user` starts the speaker on another thread, so its run may not be on its way yet.
        self.wait_for_the_speaker();
      } else {
        // The sink hears of the event in the run that lets go of it.
        self.journal.wait_for("printed", printed + 1);
      }
      self.run_behind_the_publisher("published");
    }
    self.logger = None;
    let (dropped, printed) = (self.dropped() + 2, self.journal.count("printed"));
    self.journal.note("gone on");
    self.journal.wait_for("dropped", dropped);
    self.settle();
    self.printed = self.journal.count("printed") - printed;
  }

  fn publish(&mut self, publisher: Publisher, value: Value) {
    let fault = Fault { value, journal: Arc::clone(&self.journal) };
    match publisher {
      | Publisher::Cell => {
        let fault = Mutex::new(Some(fault));
        let leaf = self.system.actor_of(Props::new(move || Leaf(fault.lock().expect("one start").take())));
        leaf.tell(PoisonPill, leaf.no_sender());
      },
      | Publisher::Dispatcher => {
        self.system.execution_context().execute(Box::new(move || panic_any(fault))).expect("the dispatcher runs");
      },
      | Publisher::Log => self.speaker.tell(Speak(Mutex::new(Some(fault))), self.speaker.no_sender()),
    }
  }

  /// Notes `entry` on the thread of the publishers, once the publisher before it is done.
  fn run_behind_the_publisher(&self, entry: &'static str) {
    let journal = Arc::clone(&self.journal);
    self.journal.wait_behind(entry, || {
      self.system.execution_context().execute(Box::new(move || journal.note(entry))).expect("the dispatcher runs");
    });
  }

  /// Waits until the speaker has handled every message that it has got so far.
  fn wait_for_the_speaker(&self) {
    self.journal.wait_behind("speaker answered", || self.speaker.tell(Ping, self.speaker.no_sender()));
  }

  /// Waits until the publishers and the logger are done with what they have got so far. The second
  /// round finds an event that the first one has only just sent.
  fn settle(&self) {
    for _ in 0..2 {
      self.run_behind_the_publisher("settled");
      if let Some(logger) = &self.logger {
        self.journal.wait_behind("logger answered", || logger.tell(Ping, logger.no_sender()));
      }
    }
  }

  /// Returns how many events with a fault the logger has received.
  pub(crate) fn logged(&self) -> usize {
    self.journal.count("logged")
  }

  /// Returns how many faults are gone.
  pub(crate) fn dropped(&self) -> usize {
    self.journal.count("dropped")
  }

  /// Returns how many events the mailbox of the stopped logger has printed.
  pub(crate) fn printed(&self) -> usize {
    self.printed
  }

  /// Returns how many `Error`s tell of a drop.
  pub(crate) fn errors(&self) -> usize {
    self.journal.count("error of the logger") + self.journal.count("error of a publisher")
  }

  /// Returns who has told of a drop.
  pub(crate) fn source(&self) -> Source {
    if self.journal.count("error of a publisher") > 0 {
      Source::OfPublisher
    } else if self.journal.count("error of the logger") > 0 {
      Source::OfLogger
    } else {
      Source::Nobody
    }
  }

  /// Returns how often `/user` was asked about a failure.
  pub(crate) fn decisions(&self) -> usize {
    self.journal.count("decided")
  }

  /// Returns whether the actors of the system still run.
  pub(crate) fn others_run(&self) -> bool {
    self.wait_for_the_speaker();
    !self.system.is_terminated()
  }
}
