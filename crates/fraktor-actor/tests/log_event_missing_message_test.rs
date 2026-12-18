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

use std::sync::{Arc, Mutex};

use std::any::Any;
use std::panic;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  std_out::StdOutLogger, Debug, Error, EventSink, Info, LogEvent, LogLevel, LogMarker, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

const SOURCE: &str = "pekko://LogEventMissingMessage/user/subject";

/// A panic payload that neither carries text nor is described, so the failure
/// it raises has no message, as a `Throwable` whose `getMessage` is `null`.
#[derive(Debug)]
struct Unlisted;

struct Thrower;

impl Actor for Thrower {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic::resume_unwind(Box::new(Unlisted));
  }
}

/// The level, message and cause name of a logged event.
type Logged = (LogLevel, Option<String>, Option<String>);

#[derive(Clone, Default)]
struct Recorded(Arc<Mutex<Vec<Logged>>>);

impl EventSink for Recorded {
  fn publish(&self, event: &dyn LogEvent) {
    if event.log_source().ends_with("/user/thrower") {
      self.0.lock().unwrap().push((
        event.level(),
        event.message().map(String::from),
        event.cause_name().map(String::from),
      ));
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

fn failure_events(name: &str, directive: Directive) -> Vec<Logged> {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(move || {
    SupervisorStrategy::one_for_one(1).with_decider(move |_, _| directive)
  }));
  let mut system =
    ActorSystem::with_setup_and_failure_catcher(name, Arc::new(ChannelBoundary::new()), setup, Arc::new(UnwindCatcher));
  attach_wait_driver(&system);
  let recorded = Recorded::default();
  system.set_event_sink(Arc::new(recorded.clone()));
  let thrower = system.actor_of_named(Props::new(|| Thrower), "thrower").expect("the thrower starts");
  system.run_until_idle();
  thrower.tell("fail", thrower.clone());
  system.run_until_idle();
  system.terminate();
  let events = recorded.0.lock().unwrap().clone();
  events.into_iter().filter(|(level, ..)| matches!(level, LogLevel::Error | LogLevel::Warning)).collect()
}

#[test]
fn a_restarted_failure_without_a_message_is_logged_as_an_error_without_one() {
  // FaultHandling.scala:404-420 logs `cause.getMessage`, which is `null` here.
  let events = failure_events("RestartWithoutMessage", Directive::Restart);

  assert_eq!(events.len(), 1, "one failure is logged: {events:?}");
  let (level, message, cause_name) = &events[0];
  assert_eq!(*level, LogLevel::Error);
  assert_eq!(*message, None, "the message is absent, not empty");
  assert!(cause_name.is_some(), "the cause is still named");
}

#[test]
fn a_resumed_failure_without_a_message_is_logged_as_a_warning_without_one() {
  let events = failure_events("ResumeWithoutMessage", Directive::Resume);

  assert_eq!(events.len(), 1, "one failure is logged: {events:?}");
  let (level, message, _) = &events[0];
  assert_eq!(*level, LogLevel::Warning);
  assert_eq!(*message, None, "the message is absent, not empty");
}

#[test]
fn without_message_keeps_every_other_fact_of_the_event() {
  let marker = LogMarker::new("audit");
  let error = Error::with_cause_name("IllegalStateException", SOURCE.to_string(), 7, "boom")
    .with_marker(marker.clone())
    .without_message();
  assert_eq!(error.message(), None);
  assert_eq!(
    (error.log_source(), error.log_class(), error.cause_name(), error.marker_name()),
    (SOURCE, 7, Some("IllegalStateException"), Some("audit"))
  );

  let warning = Warning::new(SOURCE.to_string(), 7, "careful").with_marker(marker).without_message();
  assert_eq!(warning.message(), None);
  assert_eq!((warning.log_source(), warning.marker_name()), (SOURCE, Some("audit")));

  let info = Info::new(SOURCE.to_string(), 7, "note").without_message();
  assert_eq!((info.message(), info.log_source(), info.log_class()), (None, SOURCE, 7));

  let debug = Debug::new(SOURCE.to_string(), 7, "detail").without_message();
  assert_eq!((debug.message(), debug.log_source(), debug.log_class()), (None, SOURCE, 7));
}

#[test]
fn an_event_keeps_an_empty_message_apart_from_a_missing_one() {
  let empty = Info::new(SOURCE.to_string(), 0, "");
  let missing = Info::new(SOURCE.to_string(), 0, "").without_message();

  assert_eq!(empty.message(), Some(""));
  assert_eq!(missing.message(), None);
}

#[derive(Default)]
struct Lines(Mutex<Vec<String>>);

impl StdOutLogger for Lines {
  fn println(&self, line: &str) {
    self.0.lock().unwrap().push(line.to_owned());
  }

  fn timestamp(&self, _event: &dyn LogEvent) -> String {
    String::from("T")
  }
}

#[test]
fn the_standard_output_writes_a_missing_message_as_null() {
  // StdOutLogger formats `event.message` with `%s` (Logging.scala:1020-1095).
  let lines = Lines::default();
  lines.print(&Error::new(SOURCE.to_string(), 0, "x").without_message());
  lines.print(&Warning::new(SOURCE.to_string(), 0, "x").without_message());
  lines.print(&Info::new(SOURCE.to_string(), 0, "x").without_message());
  lines.print(&Debug::new(SOURCE.to_string(), 0, "x").without_message());
  lines.print(&Info::new(SOURCE.to_string(), 0, ""));

  let printed = lines.0.lock().unwrap().clone();
  let thread = Info::new(SOURCE.to_string(), 0, "").thread_name().unwrap_or_default().to_owned();
  assert_eq!(
    printed,
    [
      format!("[ERROR] [T] [{thread}] [{SOURCE}] null"),
      format!("[WARN] [T] [{thread}] [{SOURCE}] null"),
      format!("[INFO] [T] [{thread}] [{SOURCE}] null"),
      format!("[DEBUG] [T] [{thread}] [{SOURCE}] null"),
      format!("[INFO] [T] [{thread}] [{SOURCE}] "),
    ]
  );
}
