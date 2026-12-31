// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2019-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use crate::kernel::actor::address::AddressDisplay;
use crate::kernel::tests::dilated;
use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use fraktor_actor_port::{
  sync::{LockFactory, RawLock},
  WakeSignal, WakeSignalFactory,
};
use std::{
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Barrier,
  },
  time::Duration,
};

use super::EventStream;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::std_out::StandardOutLogger;
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::logging::Error;
use crate::kernel::actor::logging::Info;
use crate::kernel::actor::logging::InitializeLogger;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::logging::LoggerInitializationError;
use crate::kernel::actor::logging::LoggerInitialized;
use crate::kernel::actor::logging::Warning;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventLogLevel;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{ChannelBoundary, CondvarSignal};

mod event_stream_init_mbt_test;
mod event_stream_logging_mbt_test;
mod event_stream_stdout_logger_mbt_test;
mod event_stream_subscriptions_mbt_test;
mod event_stream_unsubscribe_order_mbt_test;
mod event_stream_unsubscriber_mbt_test;
#[cfg(feature = "blocking-api")]
mod logger_startup_wait_mbt_test;

use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Status;
use core::slice;
use std::env;
use std::panic;
use std::thread;
use std::time::Instant;
fn installed_unsubscriber(stream: &EventStream) -> ActorRef {
  stream.setup.with(|setup| setup.unsubscriber.clone()).expect("the stream has an unsubscriber")
}

#[test]
fn unsubscriber_names_start_at_one_and_are_shared_across_systems() {
  const CHILD_ENV: &str = "FRAKTOR_TEST_UNSUBSCRIBER_NAMES_CHILD";
  if env::var_os(CHILD_ENV).is_none() {
    // Only this test can allocate unsubscriber names in the fresh process.
    let (_, module) = module_path!().split_once("::").expect("the test module has a crate prefix");
    let test_name = format!("{module}::unsubscriber_names_start_at_one_and_are_shared_across_systems");
    let output = Command::new(env::current_exe().expect("the test executable is available"))
      .args(["--exact", &test_name, "--format", "pretty"])
      .env(CHILD_ENV, "1")
      .output()
      .expect("the isolated test process starts");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
      output.status.success() && stdout.contains(&format!("test {test_name} ... ok")),
      "isolated test exited with {}\n{stdout}\n{stderr}",
      output.status
    );
    return;
  }

  let system_a = ActorSystem::new("UnsubscriberNamesA", Arc::new(ChannelBoundary::new()));
  let default_a = system_a.event_stream();
  let first = installed_unsubscriber(&default_a);
  default_a.start_unsubscriber();
  assert_eq!(installed_unsubscriber(&default_a), first, "restarting keeps the installed unsubscriber");

  let additional_a = EventStream::new(system_a.downgrade(), false);
  additional_a.start_unsubscriber();
  let second = installed_unsubscriber(&additional_a);

  let system_b = ActorSystem::new("UnsubscriberNamesB", Arc::new(ChannelBoundary::new()));
  let third = installed_unsubscriber(&system_b.event_stream());
  let paths = [first, second, third].map(|actor| actor.path().to_string_without_address());
  assert_eq!(
    paths,
    ["/system/eventStreamUnsubscriber-1", "/system/eventStreamUnsubscriber-2", "/system/eventStreamUnsubscriber-3"]
  );
}

#[test]
fn concurrent_init_unsubscriber_succeeds_for_exactly_one_caller() {
  const THREADS: usize = 8;
  const ROUNDS: usize = 256;

  let mut system = ActorSystem::new("ConcurrentInitInCrate", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let candidates: Vec<ActorRef> = (0..THREADS)
    .map(|index| system.function_ref(&format!("unsubscriber-{index}"), |_: Option<&ActorRef>, _: Message| {}))
    .collect();

  for round in 0..ROUNDS {
    let stream = EventStream::new(weak.clone(), false);
    let barrier = Barrier::new(THREADS);
    let outcomes: Vec<bool> = thread::scope(|scope| {
      let handles: Vec<_> = candidates
        .iter()
        .map(|candidate| {
          let stream = stream.clone();
          let candidate = candidate.clone();
          let barrier = &barrier;
          scope.spawn(move || {
            barrier.wait();
            stream.init_unsubscriber(candidate)
          })
        })
        .collect();
      handles.into_iter().map(|handle| handle.join().expect("caller thread panicked")).collect()
    });

    let winners: Vec<usize> = outcomes.iter().enumerate().filter_map(|(index, &won)| won.then_some(index)).collect();
    let losers = outcomes.iter().filter(|&&won| !won).count();
    let installed = installed_unsubscriber(&stream);
    assert_eq!(
      (winners.len(), losers),
      (1, THREADS - 1),
      "round {round}: expected exactly 1 winner and {} losers, got winners={winners:?} installed={}",
      THREADS - 1,
      installed.path(),
    );
    assert_eq!(
      installed, candidates[winners[0]],
      "round {round}: stored unsubscriber must match the sole winning caller",
    );
  }
}

/// The levels a default logger receives: one event of each level is
/// published and the logger reports the ones that reach it.
fn received_levels(stream: &EventStream, inbox: &mpsc::Receiver<LogLevel>) -> Vec<LogLevel> {
  while inbox.try_recv().is_ok() {}
  stream.publish(Error::new(String::from("probe"), 0, "error"));
  stream.publish(Warning::new(String::from("probe"), 0, "warning"));
  stream.publish(Info::new(String::from("probe"), 0, "info"));
  stream.publish(Debug::new(String::from("probe"), 0, "debug"));
  inbox.try_iter().collect()
}

/// A default logger that reports the level of each log event it receives.
fn level_logger(system: &mut ActorSystem) -> (ActorRef, mpsc::Receiver<LogLevel>) {
  let (sender, inbox) = mpsc::channel();
  let logger = system.function_ref("levelLogger", move |from: Option<&ActorRef>, message: Message| {
    if message.is::<InitializeLogger>() {
      if let Some(asker) = from {
        asker.tell(LoggerInitialized, asker.no_sender());
      }
      return;
    }
    let level = if message.is::<Error>() {
      LogLevel::Error
    } else if message.is::<Warning>() {
      LogLevel::Warning
    } else if message.is::<Info>() {
      LogLevel::Info
    } else if message.is::<Debug>() {
      LogLevel::Debug
    } else {
      return;
    };
    match sender.send(level) {
      | Ok(()) | Err(_) => {},
    }
  });
  (logger, inbox)
}

/// The levels a logger set to `level` listens to.
fn accepted(level: LogLevel) -> Vec<LogLevel> {
  [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug].into_iter().filter(|l| *l <= level).collect()
}

#[test]
fn concurrent_set_log_level_leaves_the_loggers_on_the_saved_level() {
  const LEVELS: [LogLevel; 4] = [LogLevel::Error, LogLevel::Warning, LogLevel::Info, LogLevel::Debug];
  const THREADS: usize = 8;
  const ROUNDS: usize = 256;

  let mut system = ActorSystem::new("ConcurrentSetLogLevel", Arc::new(ChannelBoundary::new()));
  let (logger, inbox) = level_logger(&mut system);

  for round in 0..ROUNDS {
    let stream = EventStream::new(system.downgrade(), false);
    stream.start_default_loggers(slice::from_ref(&logger), LEVELS[round % 4]).expect("the loggers start");
    let barrier = Barrier::new(THREADS);
    thread::scope(|scope| {
      for thread in 0..THREADS {
        let stream = stream.clone();
        let barrier = &barrier;
        scope.spawn(move || {
          barrier.wait();
          stream.set_log_level(LEVELS[(round + thread * 3) % 4]);
        });
      }
    });

    let saved = stream.log_level().expect("the loggers have a level");
    assert_eq!(
      received_levels(&stream, &inbox),
      accepted(saved),
      "round {round}: the loggers must listen to exactly the levels the saved level {saved:?} accepts"
    );
    stream.unsubscribe_all(Some(logger.clone()));
  }
}

/// A factory whose locks count how often they are asked for.
#[derive(Default)]
struct CountingLocks {
  asked: Arc<AtomicUsize>,
}

struct CountedLock {
  lock: Box<dyn RawLock>,
  asked: Arc<AtomicUsize>,
}

// SAFETY: every section runs in one of the lock inside.
unsafe impl RawLock for CountedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.asked.fetch_add(1, Ordering::Relaxed);
    self.lock.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.asked.fetch_add(1, Ordering::Relaxed);
    self.lock.try_lock(section)
  }
}

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(CountedLock { lock: SpinLockFactory.new_lock(), asked: Arc::clone(&self.asked) })
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

#[test]
fn the_logging_guard_takes_its_lock_from_the_factory_of_the_system() {
  let locks = Arc::new(CountingLocks::default());
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(locks.clone());
  let setup = ActorSystemSetup::empty().with_setup(prerequisites);
  let system = ActorSystem::with_setup("LoggingGuardLock", Arc::new(ChannelBoundary::new()), setup);
  let guard = system.event_stream().logging_guard;
  let before = locks.asked.load(Ordering::Relaxed);
  assert!(!guard.is_held());
  assert_eq!(locks.asked.load(Ordering::Relaxed), before + 1, "the guard sits on a lock of the system's factory");
}

#[test]
fn set_log_level_from_a_handler_inside_set_log_level_enters_again() {
  let mut system = ActorSystem::new("ReentrantSetLogLevel", Arc::new(ChannelBoundary::new()));
  let (logger, inbox) = level_logger(&mut system);
  let stream = EventStream::new(system.downgrade(), true);
  stream.start_default_loggers(slice::from_ref(&logger), LogLevel::Error).expect("the loggers start");

  // A function reference runs on the caller's stack, so the debug event of
  // the outer call's first subscription calls `set_log_level` again from
  // inside the outer call.
  let fired = Arc::new(AtomicBool::new(false));
  let reentrant = {
    let stream = stream.clone();
    let fired = fired.clone();
    system.function_ref("reentrantSetter", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Debug>() && !fired.swap(true, Ordering::SeqCst) {
        stream.set_log_level(LogLevel::Warning);
      }
    })
  };
  stream.subscribe(Some(reentrant.clone()), EventClass::of::<Debug>());
  assert!(!fired.load(Ordering::SeqCst), "nothing reached the handler before the outer call");

  // The call runs on its own thread, so a guard that made it wait for itself
  // fails the test instead of hanging it.
  let (done, finished) = mpsc::channel();
  let caller = {
    let stream = stream.clone();
    thread::spawn(move || {
      stream.set_log_level(LogLevel::Info);
      match done.send(()) {
        | Ok(()) | Err(_) => {},
      }
    })
  };
  finished
    .recv_timeout(dilated(Duration::from_secs(10)))
    .expect("set_log_level re-entered from its own call stack must not wait for itself");
  caller.join().expect("the calling thread ends");

  assert!(fired.load(Ordering::SeqCst), "the handler ran inside the outer call");
  assert_eq!(stream.log_level(), Some(LogLevel::Info), "the outer call saves its level last, as in Pekko");
  assert_eq!(received_levels(&stream, &inbox), accepted(LogLevel::Info));
  // The handler holds the stream, and the stream's table holds the handler.
  stream.unsubscribe_all(Some(reentrant));
}

#[test]
fn concurrent_start_unhandled_message_forwarder_starts_one_forwarder() {
  const THREADS: usize = 8;
  const ROUNDS: usize = 64;

  let mut system = ActorSystem::new("ConcurrentForwarder", Arc::new(ChannelBoundary::new()));
  let (sender, forwarded) = mpsc::channel();
  let observer = system.function_ref("forwardedDebugs", move |_: Option<&ActorRef>, message: Message| {
    if message.is::<Debug>() {
      match sender.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
  });
  let recipient = system.function_ref("unhandledRecipient", |_: Option<&ActorRef>, _: Message| {});

  for round in 0..ROUNDS {
    let stream = EventStream::new(system.downgrade(), false);
    stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>());
    let barrier = Barrier::new(THREADS);
    thread::scope(|scope| {
      for _ in 0..THREADS {
        let stream = stream.clone();
        let barrier = &barrier;
        scope.spawn(move || {
          barrier.wait();
          stream.start_unhandled_message_forwarder();
        });
      }
    });

    while forwarded.try_recv().is_ok() {}
    stream.publish(UnhandledMessage::new("unhandled", recipient.clone(), recipient.clone()));
    assert_eq!(forwarded.try_iter().count(), 1, "round {round}: exactly one forwarder turns the message into a Debug");
  }
}

/// Builds a system whose stream has `pekko.actor.debug.event-stream` on, a
/// recorder of its `Debug` events, a subscriber on one channel the
/// unsubscriber already watches, and a `Debug` recipient that panics on the
/// record `unsubscribing <subscriber> <removal>`.
fn stream_with_failing_debug_recipient(
  removal: &'static str,
) -> (ActorSystem, EventStream, ActorRef, EventClass, mpsc::Receiver<String>) {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("FailingDebugRecipient", Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  let (recorded_to, recorded) = mpsc::channel();
  let recorder = system.function_ref("recorder", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      drop(recorded_to.send(String::from(debug.message().expect("a debug event carries a message"))));
    }
  });
  let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});
  let trigger = format!("unsubscribing {subscriber} {removal}");
  let failing = system.function_ref("failingRecipient", move |_: Option<&ActorRef>, message: Message| {
    assert!(
      !message
        .downcast_ref::<Debug>()
        .is_some_and(|debug| debug.message().is_some_and(|text| text.starts_with(&trigger))),
      "the Debug recipient fails"
    );
  });
  stream.subscribe(Some(recorder), EventClass::of::<Debug>());
  stream.subscribe(Some(failing), EventClass::of::<Debug>());
  let channel = EventClass::of::<u32>();
  stream.subscribe(Some(subscriber.clone()), channel);
  system.run_until_idle();
  (system, stream, subscriber, channel, recorded)
}

fn unwatched(recorded: &mpsc::Receiver<String>, subscriber: &ActorRef) -> bool {
  let unwatching = format!("unwatching {subscriber}, since has no subscriptions");
  recorded.try_iter().any(|record| record == unwatching)
}

/// Pekko's `EventStream.unsubscribe(subscriber, channel)` sends the unregister
/// before it publishes the removal (EventStream.scala:71-79), so a `Debug`
/// recipient that fails does not keep the subscriber watched (#1399).
#[test]
fn unsubscribe_unwatches_even_when_a_debug_recipient_fails() {
  let (mut system, stream, subscriber, channel, recorded) = stream_with_failing_debug_recipient("from channel");

  let call = panic::catch_unwind(panic::AssertUnwindSafe(|| stream.unsubscribe(Some(subscriber.clone()), channel)));
  system.run_until_idle();

  assert!(call.is_err(), "the failure of the Debug recipient reaches the caller");
  assert!(unwatched(&recorded, &subscriber), "the unsubscriber still watches a subscriber with no subscription");
}

/// Pekko's `EventStream.unsubscribe(subscriber)` sends the unregister before it
/// publishes the removal (EventStream.scala:84-90) (#1399).
#[test]
fn unsubscribe_all_unwatches_even_when_a_debug_recipient_fails() {
  let (mut system, stream, subscriber, _, recorded) = stream_with_failing_debug_recipient("from all channels");

  let call = panic::catch_unwind(panic::AssertUnwindSafe(|| stream.unsubscribe_all(Some(subscriber.clone()))));
  system.run_until_idle();

  assert!(call.is_err(), "the failure of the Debug recipient reaches the caller");
  assert!(unwatched(&recorded, &subscriber), "the unsubscriber still watches a subscriber with no subscription");
}

/// Pekko's `StandardOutLogger` is a `MinimalActorRef`, whose
/// `sendSystemMessage` does nothing (`ActorRef.scala:475, 489`), so the
/// unsubscriber's `Watch` never ends it and the channels set up while the
/// default loggers stop keep reaching it (`event/Logging.scala:183-205`).
#[test]
fn the_unsubscriber_keeps_the_standard_out_logger_set_up_while_the_loggers_stop() {
  use crate::kernel::actor::logging::std_out::StandardOutLogger;

  let mut system = ActorSystem::new("StdoutLoggerWatched", Arc::new(ChannelBoundary::new()));
  let stream = system.event_stream();
  drop(stream.stop_default_loggers());
  system.run_until_idle();

  assert!(
    stream.bus.recipients(EventLogLevel::Warning.event_class()).contains(&StandardOutLogger::actor_ref()),
    "the unsubscriber took the standard out logger off as if it had stopped"
  );
}

struct SenderRecorder {
  senders: mpsc::Sender<ActorRef>,
}

impl Actor for SenderRecorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<u32>().is_some() {
      drop(self.senders.send(context.sender()));
    };
    Ok(())
  }
}

/// Pekko's `EventStream.publish(event, subscriber)` sends `subscriber ! event`
/// from the stream, which is no actor, so the sender is `Actor.noSender`
/// (EventStream.scala:51-54) and the subscriber reads the system's dead
/// letters as its `sender()` (AbstractDispatcher.scala:43-51) (#1810).
#[test]
fn publish_reaches_an_actor_subscriber_from_the_system_dead_letters() {
  let mut system = ActorSystem::new("PublishSenderActor", Arc::new(ChannelBoundary::new()));
  let (senders_to, senders) = mpsc::channel();
  let subscriber = system.actor_of(Props::new(move || SenderRecorder { senders: senders_to.clone() }));
  let stream = system.event_stream();
  stream.subscribe(Some(subscriber.clone()), EventClass::of::<u32>());
  system.run_until_idle();

  stream.publish(7_u32);
  system.run_until_idle();

  let sender = senders.try_recv().expect("the subscriber receives the event");
  assert_ne!(sender, subscriber, "the subscriber is not its own sender");
  assert_eq!(sender, system.dead_letters());
}

/// A function reference receives Pekko's `null` sender as `None`
/// (EventStream.scala:51-54, FunctionRef.!) (#1810).
#[test]
fn publish_reaches_a_function_reference_subscriber_with_no_sender() {
  let mut system = ActorSystem::new("PublishSenderFunction", Arc::new(ChannelBoundary::new()));
  let (senders_to, senders) = mpsc::channel();
  let subscriber = system.function_ref("subscriber", move |sender: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<u32>().is_some() {
      drop(senders_to.send(sender.cloned()));
    }
  });
  let stream = system.event_stream();
  stream.subscribe(Some(subscriber), EventClass::of::<u32>());

  stream.publish(7_u32);
  system.run_until_idle();

  assert_eq!(senders.try_recv().expect("the subscriber receives the event"), None);
}

/// The unsubscriber's `watching` record goes through the same
/// `EventStream.publish` (EventStreamUnsubscriber.scala:40-47), so its
/// recipients get no sender either, as do the stream's own `subscribing`
/// records (EventStream.scala:62-63) (#1810).
#[test]
fn debug_records_of_the_stream_and_its_unsubscriber_reach_their_recipients_with_no_sender() {
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_event_stream(true));
  let mut system = ActorSystem::with_setup("DebugRecordSender", Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  let (records_to, records) = mpsc::channel();
  let recorder = system.function_ref("recorder", move |sender: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      drop(records_to.send((String::from(debug.message().expect("a debug event carries a message")), sender.cloned())));
    }
  });
  stream.subscribe(Some(recorder), EventClass::of::<Debug>());
  system.run_until_idle();
  records.try_iter().for_each(drop);
  let subscriber = system.function_ref("subscriber", |_: Option<&ActorRef>, _: Message| {});

  stream.subscribe(Some(subscriber.clone()), EventClass::of::<u32>());
  system.run_until_idle();

  let records: Vec<(String, Option<ActorRef>)> = records.try_iter().collect();
  let subscribing = format!("subscribing {subscriber} to channel");
  let watching = format!("watching {subscriber}");
  assert!(records.iter().any(|(text, _)| text.starts_with(&subscribing)), "no subscribing record in {records:?}");
  assert!(records.iter().any(|(text, _)| text.starts_with(&watching)), "no watching record in {records:?}");
  for (text, sender) in &records {
    assert_eq!(sender, &None, "the record {text:?} carries a sender");
  }
}

enum LoggerStart {
  Asked { sender: ActorRef, logger: ActorRef },
  AnswerCameBack,
}

/// A logger that answers `InitializeLogger` the way Pekko's loggers do
/// (`EventStreamSpec.scala:53-56`, `LoggerSpec.scala:105-107`) and records
/// who asked and whether its answer came back to it.
struct AnsweringLogger {
  starts: mpsc::Sender<LoggerStart>,
}

impl Actor for AnsweringLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      let sender = context.sender();
      drop(self.starts.send(LoggerStart::Asked { sender: sender.clone(), logger: context.self_ref() }));
      context.tell(&sender, LoggerInitialized);
    } else if message.is::<LoggerInitialized>() {
      drop(self.starts.send(LoggerStart::AnswerCameBack));
    };
    Ok(())
  }
}

/// Pekko's `LoggingBus.addLogger` asks the logger with
/// `actor ? InitializeLogger(this)` (Logging.scala:216-243), so the logger's
/// `sender()` is the temporary reply address of the ask, below `/temp`, and
/// the `LoggerInitialized` it sends there does not come back to it (#1844).
#[test]
fn start_default_loggers_asks_each_logger_from_a_temporary_reply_address() {
  let mut system = ActorSystem::new("LoggerStartSender", Arc::new(ChannelBoundary::new()));
  let (starts_to, starts) = mpsc::channel();
  let logger = system.actor_of(Props::new(move || AnsweringLogger { starts: starts_to.clone() }));
  let stream = system.event_stream();

  stream.start_default_loggers(slice::from_ref(&logger), LogLevel::Info).expect("the loggers start");
  system.run_until_idle();

  let starts: Vec<LoggerStart> = starts.try_iter().collect();
  let seen: Vec<String> = starts
    .iter()
    .map(|start| match start {
      | LoggerStart::Asked { sender, .. } => format!("asked from {}", sender.path()),
      | LoggerStart::AnswerCameBack => String::from("answer came back"),
    })
    .collect();
  assert_eq!(starts.len(), 1, "the logger is asked once and its answer does not come back to it: {seen:?}");
  let LoggerStart::Asked { sender, logger: asked } = &starts[0] else {
    panic!("the answer came back to the logger");
  };
  assert_eq!(asked, &logger);
  assert_ne!(sender, &logger, "the logger is not its own asker");
  let elements = sender.path().elements();
  assert_eq!(elements.first().map(String::as_str), Some("temp"), "the asker {} is below /temp", sender.path());
}

/// A logger that answers `InitializeLogger` with `answer`, or not at all.
struct ScriptedLogger {
  answer: Option<&'static str>,
}

impl Actor for ScriptedLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      match self.answer {
        | Some("LoggerInitialized") => context.tell(&context.sender(), LoggerInitialized),
        | Some(text) => context.tell(&context.sender(), text),
        | None => {},
      }
    };
    Ok(())
  }
}

const STARTUP_TIMEOUT: Duration = Duration::from_millis(50);

struct LoggerStartWorld {
  system: ActorSystem,
  stream: EventStream,
  warnings: mpsc::Receiver<(String, String)>,
}

impl LoggerStartWorld {
  fn new(name: &str) -> Self {
    let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let stream = system.event_stream();
    stream.set_logger_startup_timeout(STARTUP_TIMEOUT);
    let (warnings_to, warnings) = mpsc::channel();
    let recorder = system.function_ref("warnings", move |_: Option<&ActorRef>, message: Message| {
      if let Some(warning) = message.downcast_ref::<Warning>() {
        drop(warnings_to.send((
          String::from(warning.log_source()),
          String::from(warning.message().expect("the event carries a message")),
        )));
      }
    });
    stream.subscribe(Some(recorder), EventLogLevel::Warning.event_class());
    system.run_until_idle();
    Self { system, stream, warnings }
  }

  fn logger(&mut self, answer: Option<&'static str>) -> ActorRef {
    self.system.actor_of(Props::new(move || ScriptedLogger { answer }))
  }

  fn warnings(&mut self) -> Vec<(String, String)> {
    self.system.run_until_idle();
    self.warnings.try_iter().collect()
  }

  fn subscribed(&self, logger: &ActorRef, level: EventLogLevel) -> bool {
    self.stream.bus.recipients(level.event_class()).contains(logger)
  }

  fn log_source(&self) -> String {
    format!("EventStream({})", AddressDisplay::new(self.system.dead_letters().path().root().address()))
  }
}

fn not_started(name: &str, response: &str) -> String {
  format!(
    "Could not start logger due to [org.apache.pekko.event.Logging$LoggerInitializationException: Logger {name} did not \
     respond with LoggerInitialized, sent instead {response}]"
  )
}

/// Pekko's `addLogger` waits `pekko.logger-startup-timeout` for the answer,
/// publishes the Warning when none comes and takes `[TIMEOUT]` as the answer,
/// which is not `LoggerInitialized`, so `startDefaultLoggers` fails with a
/// `ConfigurationError` and keeps its loggers and level
/// (event/Logging.scala:123-185, 216-243) (#1925).
#[test]
fn start_default_loggers_fails_on_a_logger_that_does_not_answer() {
  let mut world = LoggerStartWorld::new("SilentLoggerStart");
  let silent = world.logger(None);
  let stdout_before = world.subscribed(&StandardOutLogger::actor_ref(), EventLogLevel::Warning);
  let level_before = world.stream.log_level();
  let loggers_before = world.stream.setup.with(|setup| setup.loggers.clone());
  let name = String::from(silent.path().name());

  let failure =
    world.stream.start_default_loggers(slice::from_ref(&silent), LogLevel::Info).expect_err("the start fails");

  assert_eq!(failure.to_string(), not_started(&name, "[TIMEOUT]"));
  let cause = failure.with_cause_ref::<LoggerInitializationError, _>(|cause| String::from(cause.message()));
  assert_eq!(cause, Ok(Some(format!("Logger {name} did not respond with LoggerInitialized, sent instead [TIMEOUT]"))));
  let source = world.log_source();
  assert_eq!(
    world.warnings(),
    vec![(source, format!("Logger {name} did not respond within Timeout(50 milliseconds) to InitializeLogger(bus)"))]
  );
  assert_eq!(world.stream.log_level(), level_before, "the level is kept");
  assert_eq!(world.stream.setup.with(|setup| setup.loggers.clone()), loggers_before, "the loggers are kept");
  assert!(!world.subscribed(&silent, EventLogLevel::Info), "the logger is not subscribed");
  assert_eq!(world.subscribed(&StandardOutLogger::actor_ref(), EventLogLevel::Warning), stdout_before);
}

/// A logger that answers something else fails the start at once, with no
/// Warning (event/Logging.scala:236-238) (#1925).
#[test]
fn start_default_loggers_fails_on_a_logger_that_answers_something_else() {
  let mut world = LoggerStartWorld::new("WrongLoggerStart");
  let wrong = world.logger(Some("hello"));
  let name = String::from(wrong.path().name());

  let failure =
    world.stream.start_default_loggers(slice::from_ref(&wrong), LogLevel::Info).expect_err("the start fails");

  assert_eq!(failure.to_string(), not_started(&name, "hello"));
  assert_eq!(world.warnings(), vec![]);
  assert!(!world.subscribed(&wrong, EventLogLevel::Info));
}

/// `startDefaultLoggers` starts its loggers one after another, so a logger
/// started before the failing one stays subscribed, and the loggers and the
/// level are not saved (event/Logging.scala:136-160) (#1925).
#[test]
fn start_default_loggers_keeps_the_loggers_started_before_the_failing_one() {
  let mut world = LoggerStartWorld::new("PartialLoggerStart");
  let answering = world.logger(Some("LoggerInitialized"));
  let silent = world.logger(None);
  let level_before = world.stream.log_level();
  let loggers_before = world.stream.setup.with(|setup| setup.loggers.clone());

  let started = world.stream.start_default_loggers(&[answering.clone(), silent.clone()], LogLevel::Info);

  assert!(started.is_err());
  assert!(world.subscribed(&answering, EventLogLevel::Info), "the logger started first stays subscribed");
  assert!(!world.subscribed(&silent, EventLogLevel::Info));
  assert_eq!(world.stream.setup.with(|setup| setup.loggers.clone()), loggers_before);
  assert_eq!(world.stream.log_level(), level_before);
}

/// A logger that answers `LoggerInitialized` starts (#1925).
#[test]
fn start_default_loggers_starts_a_logger_that_answers() {
  let mut world = LoggerStartWorld::new("AnsweringLoggerStart");
  let answering = world.logger(Some("LoggerInitialized"));

  world.stream.start_default_loggers(slice::from_ref(&answering), LogLevel::Info).expect("the logger starts");

  assert!(world.subscribed(&answering, EventLogLevel::Info));
  assert_eq!(world.stream.log_level(), Some(LogLevel::Info));
  assert_eq!(world.warnings(), vec![]);
}

/// With a blocking wait, the start waits the whole
/// `pekko.logger-startup-timeout` for a logger that does not answer, as
/// Pekko's `Await.result(actor ? InitializeLogger(this), timeout.duration)`
/// does (event/Logging.scala:224-226) (#1925).
#[cfg(feature = "blocking-api")]
#[test]
fn start_default_loggers_waits_the_startup_timeout_for_a_logger_that_does_not_answer() {
  let timeout = dilated(Duration::from_millis(200));
  let mut world = LoggerStartWorld::new("WaitingLoggerStart");
  world.stream.set_logger_startup_timeout(timeout);
  let silent = world.logger(None);
  let started_at = Instant::now();

  let started = world.stream.start_default_loggers(slice::from_ref(&silent), LogLevel::Info);

  assert!(started.is_err(), "the start fails");
  assert!(started_at.elapsed() >= timeout, "the start gave up after {:?}, before the timeout", started_at.elapsed());
}

/// Without a blocking wait, the start drives the system until it is idle and
/// takes no answer by then as the timeout, whatever the timeout is, with
/// Pekko's Warning: the environment difference the owner approved on
/// 2026-12-08 (#1925).
#[cfg(not(feature = "blocking-api"))]
#[test]
fn start_default_loggers_times_out_once_the_system_is_idle_without_a_blocking_wait() {
  let timeout = dilated(Duration::from_secs(60));
  let mut world = LoggerStartWorld::new("IdleLoggerStart");
  world.stream.set_logger_startup_timeout(timeout);
  let silent = world.logger(None);
  let name = String::from(silent.path().name());
  let started_at = Instant::now();

  let started = world.stream.start_default_loggers(slice::from_ref(&silent), LogLevel::Info);

  assert!(started.is_err(), "the start fails");
  let limit = timeout / 2;
  assert!(started_at.elapsed() < limit, "the start waited {:?}", started_at.elapsed());
  let source = world.log_source();
  assert_eq!(
    world.warnings(),
    vec![(
      source,
      format!(
        "Logger {name} did not respond within Timeout({} milliseconds) to InitializeLogger(bus)",
        timeout.as_millis()
      )
    )]
  );
}

/// Pekko's `addLogger` publishes `Debug(logName, this.getClass, "logger " + name + " started")`
/// (`event/Logging.scala:240`) and `startDefaultLoggers` publishes
/// `Debug(logName, this.getClass, "Default Loggers started")` (`event/Logging.scala:177`) (#2026).
#[test]
fn start_default_loggers_publishes_logger_started_and_default_loggers_started_debug() {
  let mut world = LoggerStartWorld::new("DebugLoggerStart");
  let (debugs_to, debugs) = mpsc::channel();
  let recorder = world.system.function_ref("debugs", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      drop(debugs_to.send((
        String::from(debug.log_source()),
        debug.log_class(),
        String::from(debug.message().expect("a debug event carries a message")),
      )));
    }
  });
  world.stream.subscribe(Some(recorder), EventLogLevel::Debug.event_class());
  let answering = world.logger(Some("LoggerInitialized"));
  let name = String::from(answering.path().name());

  world.stream.start_default_loggers(slice::from_ref(&answering), LogLevel::Info).expect("the logger starts");
  world.system.run_until_idle();

  let source = world.log_source();
  let seen: Vec<(String, i32, String)> = debugs.try_iter().collect();
  assert_eq!(
    seen,
    vec![
      (source.clone(), super::DEBUG_LOG_CLASS, format!("logger {name} started")),
      (source, super::DEBUG_LOG_CLASS, String::from("Default Loggers started")),
    ]
  );
}

/// When the second logger fails to start, `addLogger` has already published
/// `logger <first> started`, and `Default Loggers started` is not published
/// (`event/Logging.scala:177, 240`) (#2026).
#[test]
fn start_default_loggers_does_not_publish_default_loggers_started_on_failure() {
  let mut world = LoggerStartWorld::new("DebugLoggerPartialStart");
  let (debugs_to, debugs) = mpsc::channel();
  let recorder = world.system.function_ref("debugs", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      drop(debugs_to.send((
        String::from(debug.log_source()),
        String::from(debug.message().expect("a debug event carries a message")),
      )));
    }
  });
  world.stream.subscribe(Some(recorder), EventLogLevel::Debug.event_class());
  let answering = world.logger(Some("LoggerInitialized"));
  let wrong = world.logger(Some("bad"));
  let first_name = String::from(answering.path().name());

  let started = world.stream.start_default_loggers(&[answering, wrong], LogLevel::Info);
  world.system.run_until_idle();

  assert!(started.is_err());
  let source = world.log_source();
  let seen: Vec<(String, String)> = debugs.try_iter().collect();
  assert_eq!(seen, vec![(source, format!("logger {first_name} started"))]);
}

/// If a logger's `InitializeLogger` handler calls `set_log_level` while
/// `start_default_loggers` is starting `[A, B]`, `start_default_loggers`
/// reconciles every started logger's subscriptions with the saved level
/// before returning (#1925).
#[test]
fn start_default_loggers_reconciles_subscriptions_when_set_log_level_runs_during_startup() {
  struct ReentrantLevelLogger {
    stream: EventStream,
  }
  impl Actor for ReentrantLevelLogger {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<InitializeLogger>() {
        self.stream.set_log_level(LogLevel::Error);
        context.tell(&context.sender(), LoggerInitialized);
      };
      Ok(())
    }
  }

  let mut world = LoggerStartWorld::new("ReentrantLevelLoggerStart");
  let first = world.logger(Some("LoggerInitialized"));
  world.stream.start_default_loggers(slice::from_ref(&first), LogLevel::Debug).expect("first starts");
  let stream_for_second = world.stream.clone();
  let second = world.system.actor_of(Props::new(move || ReentrantLevelLogger { stream: stream_for_second.clone() }));

  world.stream.start_default_loggers(&[first.clone(), second.clone()], LogLevel::Debug).expect("both start");

  assert_eq!(world.stream.log_level(), Some(LogLevel::Debug));
  assert!(world.subscribed(&first, EventLogLevel::Debug), "first keeps Debug subscription");
  assert!(world.subscribed(&first, EventLogLevel::Info), "first keeps Info subscription");
  assert!(world.subscribed(&second, EventLogLevel::Debug), "second has Debug subscription");
  assert!(world.subscribed(&second, EventLogLevel::Info), "second has Info subscription");
}

/// A self-sending actor cannot prevent `start_default_loggers` from reaching
/// `logger-startup-timeout` for a silent logger (#1925).
#[test]
fn start_default_loggers_times_out_even_when_another_actor_keeps_sending_to_itself() {
  struct SelfSender;
  impl Actor for SelfSender {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let me = context.self_ref();
      context.tell(&me, "tick");
      Ok(())
    }
  }

  let mut world = LoggerStartWorld::new("BusySystemLoggerStart");
  world.stream.set_logger_startup_timeout(Duration::from_millis(50));
  let busy = world.system.actor_of(Props::new(|| SelfSender));
  busy.tell("tick", busy.no_sender());
  let silent = world.logger(None);
  let name = String::from(silent.path().name());

  let failure =
    world.stream.start_default_loggers(slice::from_ref(&silent), LogLevel::Info).expect_err("must time out");

  assert_eq!(failure.to_string(), not_started(&name, "[TIMEOUT]"));
  let warnings: Vec<(String, String)> = world.warnings.try_iter().collect();
  assert_eq!(
    warnings,
    vec![(
      world.log_source(),
      format!("Logger {name} did not respond within Timeout(50 milliseconds) to InitializeLogger(bus)")
    )]
  );
}

/// A logger that replies with `Status::success(LoggerInitialized)` starts in
/// both `blocking-api` and `not(blocking-api)` builds (#1925).
#[test]
fn start_default_loggers_accepts_status_success_logger_initialized() {
  struct StatusSuccessLogger;
  impl Actor for StatusSuccessLogger {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<InitializeLogger>() {
        context.tell(&context.sender(), Status::success(LoggerInitialized));
      };
      Ok(())
    }
  }

  let mut world = LoggerStartWorld::new("StatusSuccessLoggerStart");
  let logger = world.system.actor_of(Props::new(|| StatusSuccessLogger));

  world.stream.start_default_loggers(slice::from_ref(&logger), LogLevel::Info).expect("the logger starts");

  assert!(world.subscribed(&logger, EventLogLevel::Info));
  assert_eq!(world.stream.log_level(), Some(LogLevel::Info));
  assert_eq!(world.warnings(), vec![]);
}

/// A logger that replies with `Status::failure(...)` fails the start with the
/// original cause and without publishing a timeout Warning (#1925).
#[test]
fn start_default_loggers_fails_on_status_failure_without_warning() {
  struct StatusFailureLogger;
  impl Actor for StatusFailureLogger {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<InitializeLogger>() {
        context.tell(&context.sender(), Status::failure(ConfigurationError::new(String::from("boom"))));
      };
      Ok(())
    }
  }

  let mut world = LoggerStartWorld::new("StatusFailureLoggerStart");
  let logger = world.system.actor_of(Props::new(|| StatusFailureLogger));

  let failure = world.stream.start_default_loggers(slice::from_ref(&logger), LogLevel::Info).expect_err("must fail");

  assert!(failure.to_string().contains("boom"), "expected cause in failure: {failure}");
  assert_eq!(world.warnings(), vec![]);
  assert!(!world.subscribed(&logger, EventLogLevel::Info));
}

/// A logger whose `InitializeLogger` handler exceeds `logger-startup-timeout`
/// before replying is rejected as timed out with the timeout Warning in both
/// `blocking-api` and `not(blocking-api)` builds (#1925).
#[test]
fn start_default_loggers_rejects_a_reply_that_arrives_after_the_timeout() {
  struct SlowLogger {
    delay: Duration,
  }
  impl Actor for SlowLogger {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<InitializeLogger>() {
        thread::sleep(self.delay);
        context.tell(&context.sender(), LoggerInitialized);
      };
      Ok(())
    }
  }

  let mut world = LoggerStartWorld::new("SlowLoggerStart");
  world.stream.set_logger_startup_timeout(Duration::from_millis(20));
  let slow = world.system.actor_of(Props::new(|| SlowLogger { delay: Duration::from_millis(50) }));
  let name = String::from(slow.path().name());

  let failure = world.stream.start_default_loggers(slice::from_ref(&slow), LogLevel::Info).expect_err("must time out");

  assert_eq!(failure.to_string(), not_started(&name, "[TIMEOUT]"));
  assert_eq!(
    world.warnings(),
    vec![(
      world.log_source(),
      format!("Logger {name} did not respond within Timeout(20 milliseconds) to InitializeLogger(bus)")
    )]
  );
  assert!(!world.subscribed(&slow, EventLogLevel::Info));
}

/// With `debug = true`, a function-ref subscriber to `Debug` that calls
/// `set_log_level(Error)` reentrantly during startup notifications must leave
/// the saved level and every started logger's subscriptions consistent (#1925).
#[test]
fn start_default_loggers_keeps_subscriptions_consistent_when_debug_callback_reenters_set_log_level() {
  let mut system = ActorSystem::new("DebugReentrantSetLogLevel", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  stream.set_logger_startup_timeout(STARTUP_TIMEOUT);
  let first = system.actor_of(Props::new(|| ScriptedLogger { answer: Some("LoggerInitialized") }));
  let second = system.actor_of(Props::new(|| ScriptedLogger { answer: Some("LoggerInitialized") }));
  stream.start_default_loggers(slice::from_ref(&first), LogLevel::Debug).expect("first starts");

  let trigger_stream = stream.clone();
  let second_path = second.path().to_string();
  let fired = Arc::new(spin::Mutex::new(false));
  let fired_slot = Arc::clone(&fired);
  let watcher = system.function_ref("debug_watcher", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      if debug.message().is_some_and(|text| text.contains(&second_path)) {
        let mut already = fired_slot.lock();
        if !*already {
          *already = true;
          drop(already);
          trigger_stream.set_log_level(LogLevel::Error);
        }
      }
    }
  });
  stream.subscribe(Some(watcher), EventLogLevel::Debug.event_class());

  stream.start_default_loggers(&[first.clone(), second.clone()], LogLevel::Debug).expect("both start");

  assert!(*fired.lock(), "reentrant set_log_level callback must have fired");
  let saved = stream.log_level().expect("log level is saved");
  for logger in [&first, &second] {
    for candidate in [EventLogLevel::Error, EventLogLevel::Warning, EventLogLevel::Info, EventLogLevel::Debug] {
      assert_eq!(
        stream.bus.recipients(candidate.event_class()).contains(logger),
        LogLevel::from(candidate) <= saved,
        "logger {} subscription for {:?} must match saved level {:?}",
        logger.path(),
        candidate,
        saved,
      );
    }
  }
}

/// Design §4.12 (#2446): `EventStreamUnsubscriber` holds only an
/// `EventStreamBusWeak`, so dropping a standalone `EventStream` while the
/// system is still running frees its subscription table immediately, and
/// dropping the system frees the system stream's table as well.
#[test]
fn unsubscriber_actor_holds_bus_weakly_without_reference_cycle() {
  let mut system = ActorSystem::new("UnsubscriberWeakBus", Arc::new(ChannelBoundary::new()));
  let system_bus_weak = system.event_stream().downgrade();

  let standalone_bus_weak = {
    let stream = EventStream::new(system.downgrade(), false);
    stream.start_unsubscriber();
    let actor = system.actor_of(Props::empty());
    assert!(stream.subscribe(Some(actor), EventClass::of::<u32>()));
    system.run_until_idle();
    let unsubscriber = installed_unsubscriber(&stream);
    assert!(
      unsubscriber.mailbox_endpoint().is_some(),
      "EventStreamUnsubscriber must be a real actor with a mailbox: {unsubscriber}"
    );
    stream.downgrade()
  };

  assert!(
    standalone_bus_weak.upgrade().is_none(),
    "live EventStreamUnsubscriber actor must not retain a dropped standalone EventStreamBus"
  );
  system.terminate_and_run();
  drop(system);
  assert!(
    system_bus_weak.upgrade().is_none(),
    "dropped ActorSystem must not leak its EventStreamBus via EventStreamUnsubscriber"
  );
}

/// Pekko `EventStreamUnsubscriber.start` (`EventStreamUnsubscriber.scala:91-93`)
/// publishes `registering unsubscriber with EventStream` from log source
/// `EventStreamUnsubscriber` before `initUnsubscriber` publishes
/// `initialized unsubscriber to: <unsubscriber>, registering <N> initial subscribers with it`.
#[test]
fn start_unsubscriber_publishes_registering_and_initialized_debug_lines_in_pekko_order() {
  let mut system = ActorSystem::new("UnsubscriberStartLogs", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), true);
  let (recorded_to, recorded) = mpsc::channel();
  let observer = system.function_ref("observer", move |_: Option<&ActorRef>, message: Message| {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      drop(recorded_to.send((
        String::from(debug.log_source()),
        debug.log_class(),
        String::from(debug.message().unwrap_or_default()),
      )));
    }
  });
  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>()));

  stream.start_unsubscriber();
  system.run_until_idle();

  let unsubscriber = installed_unsubscriber(&stream);
  let events: Vec<(String, i32, String)> = recorded.try_iter().collect();
  assert_eq!(
    events,
    vec![
      (String::from("EventStreamUnsubscriber"), 0, String::from("registering unsubscriber with EventStream")),
      (
        String::from("EventStream"),
        0,
        format!("initialized unsubscriber to: {unsubscriber}, registering 1 initial subscribers with it"),
      ),
      (
        String::from("EventStreamUnsubscriber"),
        0,
        format!("watching {observer} in order to unsubscribe from EventStream when it terminates"),
      ),
    ]
  );
}
