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

// A log publisher asks a `LoggingFilter` before it publishes, as Pekko's
// `LoggingAdapter` does (#1219). `Logging(bus, …)` asks a
// `DefaultLoggingFilter` over the bus's level, and an actor's log asks the
// system's filter, `pekko.logging-filter`.

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{
  filter::{LoggingFilter, LoggingFilterSetup},
  marker::LogMarkerAdapter,
  ActorLogClass, Info, LogClass, LogEvent, LogLevel, LogMarker, LogPublisher, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DiagnosticActorLogging, Props};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Seen = Arc<Mutex<Vec<String>>>;

fn record_info_and_warning(spec: &mut FraktorSpec) -> Seen {
  let seen: Seen = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("log-recorder", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(info) = message.downcast_ref::<Info>() {
      sink.lock().unwrap().push(format!("info:{}", info.message().expect("the event carries a message")));
    } else if let Some(warning) = message.downcast_ref::<Warning>() {
      sink.lock().unwrap().push(format!("warning:{}", warning.message().expect("the event carries a message")));
    }
  });
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<Info>()));
  assert!(stream.subscribe(Some(listener), EventClass::of::<Warning>()));
  seen
}

fn await_seen(spec: &mut FraktorSpec, seen: &Seen, last: &str) -> Vec<String> {
  spec.await_cond(|| seen.lock().unwrap().iter().any(|entry| entry == last), Duration::from_secs(5));
  seen.lock().unwrap().clone()
}

fn publisher(stream: &EventStream) -> LogPublisher {
  LogPublisher::new(stream, "LoggingFilterTest", LogClass::new(0))
}

#[test]
fn a_publisher_from_the_stream_publishes_only_the_levels_of_the_stream() {
  let mut spec = FraktorSpec::new("LoggingFilterStreamLevel");
  let seen = record_info_and_warning(&mut spec);
  let stream = spec.system().event_stream();
  stream.set_log_level(LogLevel::Warning);
  let log = publisher(&stream);

  assert!(!log.is_info_enabled());
  assert!(log.is_warning_enabled());
  assert!(log.is_error_enabled());
  log.log::<&str>(LogLevel::Info, "below the level", &[]);
  log.log::<&str>(LogLevel::Warning, "at the level", &[]);

  assert_eq!(await_seen(&mut spec, &seen, "warning:at the level"), ["warning:at the level"]);
  spec.terminate();
}

#[test]
fn a_change_of_the_stream_level_changes_what_the_publisher_publishes() {
  let mut spec = FraktorSpec::new("LoggingFilterLevelChange");
  let seen = record_info_and_warning(&mut spec);
  let stream = spec.system().event_stream();
  stream.set_log_level(LogLevel::Warning);
  let log = publisher(&stream);
  log.log::<&str>(LogLevel::Info, "before the change", &[]);

  stream.set_log_level(LogLevel::Info);
  assert!(log.is_info_enabled());
  log.log::<&str>(LogLevel::Info, "after the change", &[]);

  assert_eq!(await_seen(&mut spec, &seen, "info:after the change"), ["info:after the change"]);
  spec.terminate();
}

/// Pekko's `LoggingAdapter.isEnabled` answers `false` for `OffLevel`, and a
/// stream set to `OffLevel` turns every level down.
#[test]
fn a_stream_set_to_off_publishes_no_level() {
  let mut spec = FraktorSpec::new("LoggingFilterOff");
  let seen = record_info_and_warning(&mut spec);
  let stream = spec.system().event_stream();
  let log = publisher(&stream);
  assert!(!log.is_enabled(LogLevel::Off));

  stream.set_log_level(LogLevel::Off);
  assert!(!log.is_error_enabled());
  log.log::<&str>(LogLevel::Warning, "while off", &[]);
  stream.set_log_level(LogLevel::Warning);
  log.log::<&str>(LogLevel::Warning, "after off", &[]);

  assert_eq!(await_seen(&mut spec, &seen, "warning:after off"), ["warning:after off"]);
  spec.terminate();
}

#[test]
fn the_system_stream_starts_at_the_configured_level() {
  let mut spec = FraktorSpec::new("LoggingFilterSystemLevel");
  let seen = record_info_and_warning(&mut spec);
  let log = publisher(&spec.system().event_stream());

  assert!(!log.is_debug_enabled());
  assert!(log.is_info_enabled());
  log.log::<&str>(LogLevel::Info, "at the configured level", &[]);

  assert_eq!(await_seen(&mut spec, &seen, "info:at the configured level"), ["info:at the configured level"]);
  spec.terminate();
}

/// Pekko's `LoggingBus` starts at `OffLevel`, so the filter of a stream made
/// directly passes no level until one is set (`Logging.scala:53`,
/// `1621-1630`, #1616).
#[test]
fn a_stream_made_directly_publishes_no_level_until_one_is_set() {
  let mut spec = FraktorSpec::new("LoggingFilterNoLevel");
  let seen: Seen = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener =
    spec.system_mut().function_ref("direct-recorder", move |_sender: Option<&ActorRef>, message: Message| {
      if let Some(warning) = message.downcast_ref::<Warning>() {
        sink.lock().unwrap().push(format!("warning:{}", warning.message().expect("the event carries a message")));
      }
    });
  let stream = EventStream::new(spec.system().downgrade(), false);
  assert!(stream.subscribe(Some(listener), EventClass::of::<Warning>()));
  let log = publisher(&stream);

  assert!(!log.is_error_enabled());
  assert!(!log.is_warning_enabled());
  assert!(!log.is_info_enabled());
  assert!(!log.is_debug_enabled());
  log.log::<&str>(LogLevel::Warning, "before a level", &[]);
  stream.set_log_level(LogLevel::Warning);
  assert!(log.is_warning_enabled());
  assert!(!log.is_info_enabled());
  log.log::<&str>(LogLevel::Warning, "after a level", &[]);

  assert_eq!(await_seen(&mut spec, &seen, "warning:after a level"), ["warning:after a level"]);
  spec.terminate();
}

#[test]
fn a_marker_adapter_asks_the_stream_level() {
  let mut spec = FraktorSpec::new("LoggingFilterMarker");
  let seen = record_info_and_warning(&mut spec);
  let stream = spec.system().event_stream();
  stream.set_log_level(LogLevel::Warning);
  let marked = LogMarkerAdapter::new(stream.clone(), "LoggingFilterTest", LogClass::new(0));
  marked.info(LogMarker::security(), "below the level");
  publisher(&stream).log::<&str>(LogLevel::Warning, "the end", &[]);

  assert_eq!(await_seen(&mut spec, &seen, "warning:the end"), ["warning:the end"]);
  spec.terminate();
}

/// Turns down informational events from the actor type `Quiet`.
struct QuietFilter;

impl LoggingFilter for QuietFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    log_class != Some(ActorLogClass::of::<Quiet>())
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

struct Quiet {
  log: LogPublisher,
}

impl Actor for Quiet {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.log::<&str>(LogLevel::Info, text, &[]);
      self.log.log::<&str>(LogLevel::Warning, text, &[]);
    };
    Ok(())
  }
}

impl DiagnosticActorLogging for Quiet {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}

#[test]
fn an_actor_log_asks_the_filter_of_the_system_and_a_stream_log_does_not() {
  let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(|_stream| {
    let filter: Arc<dyn LoggingFilter> = Arc::new(QuietFilter);
    filter
  }));
  let mut spec = FraktorSpec::with_setup("LoggingFilterSystem", setup);
  let seen = record_info_and_warning(&mut spec);
  let quiet = spec.system_mut().actor_of(Props::diagnostic(|log| Quiet { log }));

  quiet.tell("from the actor", spec.system().dead_letters());
  assert_eq!(await_seen(&mut spec, &seen, "warning:from the actor"), ["warning:from the actor"]);

  publisher(&spec.system().event_stream()).log::<&str>(LogLevel::Info, "from the stream", &[]);
  assert_eq!(await_seen(&mut spec, &seen, "info:from the stream"), ["warning:from the actor", "info:from the stream"]);
  spec.terminate();
}

/// Keeps the event stream it was built from, reaches it again when it is
/// dropped, and records that it was dropped.
struct StreamKeepingFilter {
  stream: EventStream,
  dropped: Arc<AtomicBool>,
}

impl Drop for StreamKeepingFilter {
  fn drop(&mut self) {
    self.stream.set_log_level(LogLevel::Info);
    self.dropped.store(true, Ordering::SeqCst);
  }
}

impl LoggingFilter for StreamKeepingFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

#[test]
fn a_filter_that_keeps_the_stream_is_dropped_when_the_system_terminates_and_may_reach_it() {
  let dropped = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&dropped);
  let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(move |stream| {
    let filter: Arc<dyn LoggingFilter> =
      Arc::new(StreamKeepingFilter { stream: stream.clone(), dropped: Arc::clone(&flag) });
    filter
  }));
  let mut spec = FraktorSpec::with_setup("LoggingFilterRelease", setup);
  spec.terminate();
  drop(spec);

  assert!(
    dropped.load(Ordering::SeqCst),
    "the filter is released outside the stream's lock, so its drop can reach the stream, not kept alive by it"
  );
}

/// Pekko makes the filter before the provider (`ActorSystem.scala:987, 998`),
/// so `startUnsubscriber` finds no guardian for its actor and throws.
#[test]
fn a_filter_factory_that_starts_the_unsubscriber_stops_the_start_of_the_system() {
  let setup = ActorSystemSetup::empty().with_setup(LoggingFilterSetup::new(|stream| {
    stream.start_unsubscriber();
    let filter: Arc<dyn LoggingFilter> = Arc::new(QuietFilter);
    filter
  }));
  let started =
    panic::catch_unwind(AssertUnwindSafe(|| FraktorSpec::with_setup("LoggingFilterStartsUnsubscriber", setup)));

  let cause = started.err().expect("the system being made has no actors yet");
  assert_eq!(
    cause.downcast_ref::<&str>(),
    Some(&"the actor system of the event stream is still being made and has no actors yet")
  );
}
