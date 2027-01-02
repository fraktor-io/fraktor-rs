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

//! Tests of `TracingLogger` behaviour that `Slf4jLoggerSpec` does not check.

// `TracingLogger` behaviour that `Slf4jLoggerSpec` does not check (#1219).

use std::slice;
mod support {
  mod captured_event;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use tracing_capture::TracingCapture;
}

use std::{
  collections::BTreeMap,
  fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    error::ActorKilledError,
    logging::{
      downcast_log_event, empty_mdc, marker::LogMarkerAdapter, slf4j::Slf4jRecord, Error, Info, LogClass, LogLevel,
      LogMarker, LogPublisher, LoggerInitialized, Mdc, MdcValue, Warning,
    },
    supervision::{ActorError, Directive, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
  routing::Routee,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use support::{CapturedEvent, TracingCapture};
use tracing_core::metadata::Level;

fn start(system_name: &str) -> (FraktorSpec, &'static TracingCapture) {
  let capture = TracingCapture::install();
  let mut spec = FraktorSpec::new(system_name);
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  spec.system().event_stream().start_default_loggers(&[logger], LogLevel::Info).expect("the loggers start");
  (spec, capture)
}

#[test]
fn a_message_that_is_not_a_log_event_is_unhandled() {
  TracingCapture::install();
  let mut spec = FraktorSpec::new("TracingLoggerUnhandled");
  let seen: Arc<Mutex<Vec<UnhandledMessage>>> = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("unhandled", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      sink.lock().unwrap().push(unhandled.clone());
    }
  });
  spec.system().event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  spec
    .system()
    .event_stream()
    .start_default_loggers(slice::from_ref(&logger), LogLevel::Info)
    .expect("the loggers start");

  logger.tell(String::from("not a log event"), spec.system().dead_letters());
  logger.tell(LoggerInitialized, spec.system().dead_letters());

  let is_ours = |unhandled: &UnhandledMessage| {
    unhandled.message().downcast_ref::<String>().is_some_and(|text| text == "not a log event")
  };
  spec
    .await_cond(|| seen.lock().unwrap().iter().any(is_ours) && seen.lock().unwrap().len() >= 2, Duration::from_secs(5));
  let seen = seen.lock().unwrap();
  assert_eq!(seen.len(), 2, "the stray messages are unhandled, the logger's own LoggerInitialized is not");
  assert!(seen.iter().all(|unhandled| unhandled.recipient() == &logger));
  assert!(seen.iter().any(|unhandled| unhandled.message().is::<LoggerInitialized>()));
  drop(seen);
  spec.terminate();
}

#[test]
fn a_str_value_in_the_diagnostic_context_is_its_text() {
  const SOURCE: &str = "TracingLoggerStrMdc";
  let (mut spec, capture) = start("TracingLoggerStrMdc");
  let mut mdc = Mdc::new();
  mdc.insert(String::from("user"), MdcValue::new("alice"));
  mdc.insert(String::from("count"), MdcValue::from(3_i32));
  let mut log = LogPublisher::new(&spec.system().event_stream(), SOURCE, LogClass::new(0));
  log.set_mdc(Some(&mdc));
  log.log::<&str>(LogLevel::Info, "with a str", &[]);

  let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(SOURCE);
  spec.await_cond(|| !capture.events(pick).is_empty(), Duration::from_secs(5));
  let event = capture.events(pick).remove(0);
  assert_eq!(event.level, Level::INFO);
  assert_eq!(event.target, SOURCE);
  assert_eq!(
    event.names(),
    [
      "message",
      "count",
      "pekkoAddress",
      "pekkoSource",
      "pekkoTimestamp",
      "pekkoUid",
      "sourceActorSystem",
      "sourceThread",
      "user"
    ]
  );
  assert_eq!(event.field("user"), Some("alice"));
  assert_eq!(event.field("count"), Some("3"));
  spec.terminate();
}

/// Pekko puts a marker's properties in SLF4J's MDC (`Slf4jLogger.scala:137-143`),
/// apart from the message, the marker and the cause, and puts `pekkoSource`
/// after them: a property named `message` is a second field of that name, and
/// one named `pekkoSource` gives way to the logger's (#1354).
#[test]
fn a_marker_property_named_like_a_field_of_the_event() {
  const SOURCE: &str = "TracingLoggerMarkerNames";
  let (mut spec, capture) = start("TracingLoggerMarkerNames");
  let mut properties = Mdc::new();
  properties.insert(String::from("message"), MdcValue::from("from the marker"));
  properties.insert(String::from("pekkoSource"), MdcValue::from("from the marker"));
  LogMarkerAdapter::new(spec.system().event_stream(), SOURCE, LogClass::new(0))
    .info(LogMarker::with_properties("named", properties), "the message");

  let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(SOURCE);
  spec.await_cond(|| !capture.events(pick).is_empty(), Duration::from_secs(5));
  let event = capture.events(pick).remove(0);
  assert_eq!(
    event.names(),
    [
      "message",
      "marker",
      "message",
      "pekkoAddress",
      "pekkoSource",
      "pekkoTimestamp",
      "pekkoUid",
      "sourceActorSystem",
      "sourceThread"
    ]
  );
  assert_eq!(event.fields[0].1, "the message");
  assert_eq!(event.fields[2].1, "from the marker");
  spec.terminate();
}

#[test]
fn source_thread_and_pekko_timestamp_capture_event_origin() {
  const SOURCE: &str = "TracingLoggerOriginThread";
  let (mut spec, capture) = start("TracingLoggerOriginThread");
  let stream = spec.system().event_stream();
  thread::Builder::new()
    .name(String::from("custom-log-producer-thread"))
    .spawn(move || {
      LogPublisher::new(&stream, SOURCE, LogClass::new(0)).log::<&str>(LogLevel::Info, "from custom thread", &[]);
    })
    .expect("spawn producer thread")
    .join()
    .expect("join producer thread");

  let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(SOURCE);
  spec.await_cond(|| !capture.events(pick).is_empty(), Duration::from_secs(5));
  let event = capture.events(pick).remove(0);
  assert_eq!(event.field("sourceThread"), Some("custom-log-producer-thread"));
  let ts = event.field("pekkoTimestamp").expect("event carries pekkoTimestamp");
  assert_eq!(ts.len(), 15, "UTC timestamp format HH:mm:ss.SSSUTC: {ts}");
  assert!(ts.ends_with("UTC"), "UTC suffix: {ts}");
  spec.terminate();
}

#[test]
fn event_mdc_overrides_source_thread_and_pekko_timestamp() {
  const SOURCE: &str = "TracingLoggerMdcOverrideOrigin";
  let (mut spec, capture) = start("TracingLoggerMdcOverrideOrigin");
  let mut mdc = Mdc::new();
  mdc.insert(String::from("sourceThread"), MdcValue::new("override-thread"));
  mdc.insert(String::from("pekkoTimestamp"), MdcValue::new("override-ts"));
  let mut log = LogPublisher::new(&spec.system().event_stream(), SOURCE, LogClass::new(0));
  log.set_mdc(Some(&mdc));
  log.log::<&str>(LogLevel::Info, "overridden origin", &[]);

  let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(SOURCE);
  spec.await_cond(|| !capture.events(pick).is_empty(), Duration::from_secs(5));
  let event = capture.events(pick).remove(0);
  assert_eq!(event.field("sourceThread"), Some("override-thread"));
  assert_eq!(event.field("pekkoTimestamp"), Some("override-ts"));
  spec.terminate();
}

/// `Slf4jLogger` logs a missing message of an event with a cause as the
/// cause's message, and otherwise as `null` (`Slf4jLogger.scala:94-128`).
#[test]
fn a_missing_message_is_logged_as_the_cause_message_or_null() {
  let (mut spec, capture) = start("TracingLoggerMissingMessage");
  let stream = spec.system().event_stream();
  let caused = FailureCause::from_actor_error(ActorError::message("boom"));
  stream.publish(Error::with_failure_cause(&caused, String::from("caused"), 0, "x").without_message());
  stream.publish(Error::with_cause_name("IllegalStateException", String::from("silent"), 0, "x").without_message());
  stream.publish(Warning::new(String::from("uncaused"), 0, "x").without_message());
  stream.publish(Info::new(String::from("info"), 0, "x").without_message());
  stream.publish(Info::new(String::from("empty"), 0, ""));

  let message_of = |source: &str| {
    capture
      .events(|event: &CapturedEvent| event.field("pekkoSource") == Some(source))
      .first()
      .map(|event| event.field("message").map(String::from))
  };
  spec.await_cond(|| message_of("empty").is_some(), Duration::from_secs(5));
  assert_eq!(
    ["caused", "silent", "uncaused", "info", "empty"].map(message_of),
    [
      Some(Some(String::from("boom"))),
      Some(Some(String::from("null"))),
      Some(Some(String::from("null"))),
      Some(Some(String::from("null"))),
      Some(Some(String::new())),
    ]
  );
  spec.terminate();
}

/// An application's own cause whose `Debug` text is that of `Error.NoCause`.
#[derive(Debug)]
struct NoCause;

impl fmt::Display for NoCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("disk full")
  }
}

/// `Slf4jLogger` hands the cause of a warning on as it is, and leaves out
/// `Error.NoCause` for an error alone (`Slf4jLogger.scala:94-118`).
#[test]
fn only_an_error_leaves_out_no_cause() {
  let (mut spec, capture) = start("TracingLoggerNoCause");
  let stream = spec.system().event_stream();
  stream.publish(Warning::with_cause(NoCause, String::from("no-cause-warning"), 0, "x", empty_mdc()));
  stream.publish(Error::new(String::from("no-cause-error"), 0, "x"));
  stream.publish(Error::with_cause_name("IllegalStateException", String::from("real-cause-error"), 0, "x"));

  let cause_of = |source: &str| {
    capture
      .events(|event: &CapturedEvent| event.field("pekkoSource") == Some(source))
      .first()
      .map(|event| event.field("cause").map(String::from))
  };
  spec.await_cond(|| cause_of("real-cause-error").is_some(), Duration::from_secs(5));
  assert_eq!(
    ["no-cause-warning", "no-cause-error", "real-cause-error"].map(cause_of),
    [Some(Some(String::from("NoCause"))), Some(None), Some(Some(String::from("IllegalStateException")))]
  );
  spec.terminate();
}

/// `Slf4jLogger` leaves out `Error.NoCause` alone, which it compares by
/// identity (`Slf4jLogger.scala:96-104`), and no cause that only has its name
/// (#3939).
#[test]
fn a_real_cause_called_no_cause_is_logged_and_no_cause_itself_is_not() {
  const REAL: &str = "TracingLoggerRealNoCause";
  const SILENT: &str = "TracingLoggerSilentNoCause";
  const NONE: &str = "TracingLoggerNoCause";
  let (mut spec, capture) = start("TracingLoggerNoCauseIdentity");
  let stream = spec.system().event_stream();
  LogPublisher::new(&stream, REAL, LogClass::new(0)).error::<_, &str>(Arc::new(NoCause), "failed", &[]);
  let seen = Arc::new(Mutex::new(None));
  let sink = Arc::clone(&seen);
  let listener = spec.system_mut().function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    *sink.lock().unwrap() = message.downcast_ref::<Error>().cloned();
  });
  assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<Error>()));
  LogPublisher::new(&stream, SILENT, LogClass::new(0)).error::<_, &str>(Arc::new(NoCause), "failed", &[]);
  assert!(stream.unsubscribe(Some(listener), EventClass::of::<Error>()));
  let error = seen.lock().unwrap().take().expect("the stream delivers the error as it is published");
  stream.publish(error.without_message());
  stream.publish(Error::new(NONE.to_owned(), 0, "failed"));

  let logged = |source: &str| {
    let events = capture.events(|event: &CapturedEvent| event.field("pekkoSource") == Some(source));
    events.last().map(|event| (event.field("message").map(String::from), event.field("cause").map(String::from)))
  };
  spec.await_cond(|| logged(NONE).is_some(), Duration::from_secs(5));
  let cause = Some(String::from("NoCause: disk full"));
  assert_eq!(logged(REAL), Some((Some(String::from("failed")), cause.clone())));
  assert_eq!(logged(SILENT), Some((Some(String::from("disk full")), cause)), "a missing message is the cause's");
  assert_eq!(logged(NONE), Some((Some(String::from("failed")), None)));
  spec.terminate();
}

/// The events of this test, each with its message and the name of its throwable as Pekko hands them
/// to SLF4J (Slf4jLogger.scala:94-128). The test of `LoggingEvent` has the same ones.
fn slf4j_cases(source: &str) -> Vec<(Message, Option<&'static str>, Option<&'static str>)> {
  let source = || source.to_owned();
  let entries =
    |keys: &[&str], value: &str| -> Mdc { keys.iter().map(|key| ((*key).to_owned(), MdcValue::from(value))).collect() };
  let properties = entries(&["pekkoSource", "sourceThread", "pekkoTimestamp", "tenant", "user"], "marker");
  let marker = LogMarker::with_properties("marker", properties);
  let context = entries(&["sourceThread", "user"], "context");
  vec![
    (Message::new(Info::new(source(), 0, "")), Some(""), None),
    (Message::new(Info::new(source(), 0, "").without_message()), Some("null"), None),
    (Message::new(Error::new(source(), 0, "").without_message()), None, None),
    (Message::new(Error::with_cause_name("NoCause", source(), 0, "failed")), Some("failed"), Some("NoCause")),
    (
      Message::new(Error::with_cause_name("AskTimeoutException", source(), 0, "").without_message()),
      None,
      Some("AskTimeoutException"),
    ),
    (
      Message::new(Info::new(source(), 0, "marked").with_marker(marker.clone()).with_diagnostics(context, None)),
      Some("marked"),
      None,
    ),
    (
      Message::new(Warning::new(source(), 0, "named").with_marker(marker).with_logger_name("named".to_owned())),
      Some("named"),
      None,
    ),
  ]
}

/// The entries of the marker and of the context that the MDC of an event of `slf4j_cases` keeps
/// (Slf4jLogger.scala:136-153).
fn kept_entries(message: Option<&str>) -> [(&'static str, Option<&'static str>); 2] {
  match message {
    | Some("marked") => [("tenant", Some("marker")), ("user", Some("context"))],
    | Some("named") => [("tenant", Some("marker")), ("user", Some("marker"))],
    | _ => [("tenant", None), ("user", None)],
  }
}

#[test]
fn each_event_is_logged_with_what_slf4j_logger_hands_on() {
  const SOURCE: &str = "TracingLoggerSlf4jCases";
  let (mut spec, capture) = start(SOURCE);
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  let pick = |event: &CapturedEvent| event.field("sourceActorSystem") == Some(SOURCE);
  for (index, (message, text, throwable)) in slf4j_cases(SOURCE).into_iter().enumerate() {
    Routee::ActorRef(logger.clone()).send(message.clone(), spec.system().dead_letters());
    spec.await_cond(|| capture.events(pick).len() == index + 1, Duration::from_secs(5));
    let written = capture.events(pick).remove(index);
    let event = downcast_log_event(&message).expect("a log event");
    let record = Slf4jRecord::new(event);

    assert_eq!(written.target, event.logger_name().unwrap_or(SOURCE), "case {index}");
    assert_eq!(written.field("message"), Some(text.unwrap_or("null")), "case {index}");
    assert_eq!(written.field("cause"), throwable, "case {index}");
    assert_eq!(written.field("pekkoSource"), Some(SOURCE), "case {index}");
    for (key, value) in kept_entries(text) {
      assert_eq!(written.field(key), value, "case {index}: {key}");
    }
    let of_system = ["sourceActorSystem", "pekkoAddress", "pekkoUid"];
    let parts = ["message", "marker", "cause"];
    let entries: BTreeMap<String, String> = written
      .fields
      .into_iter()
      .filter(|(name, _)| !of_system.contains(&name.as_str()) && !parts.contains(&name.as_str()))
      .collect();
    assert_eq!(entries, record.mdc(None), "case {index}");
  }
  spec.terminate();
}

/// Logback prints the throwable that `Slf4jLogger` hands on with a line `Caused by: ` for each
/// `getCause` below it, so the reason of a failed check is in the log (#3709).
#[test]
fn the_cause_is_logged_with_every_failure_below_it() {
  const SOURCE: &str = "TracingLoggerNestedCause";
  let (mut spec, capture) = start("TracingLoggerNestedCauses");
  let middle = ActorError::custom(String::from("middle cause")).with_cause(ActorError::custom("root cause"));
  let cause = FailureCause::from_actor_error(ActorError::custom("outer cause").with_cause(middle));
  spec.system().event_stream().publish(Error::with_failure_cause(&cause, SOURCE.to_owned(), 0, "failed"));

  let logged = || {
    let events = capture.events(|event: &CapturedEvent| event.field("pekkoSource") == Some(SOURCE));
    events.last().and_then(|event| event.field("cause").map(String::from))
  };
  spec.await_cond(|| logged().is_some(), Duration::from_secs(5));
  let text = logged().expect("the error has a cause");
  let lines: Vec<&str> = text.lines().collect();
  let [outer, below @ ..] = lines.as_slice() else { panic!("a cause has a text") };
  assert!(outer.ends_with("outer cause"), "{text}");
  assert_eq!(below, ["Caused by: alloc::string::String: middle cause", "Caused by: &str: root cause"], "{text}");
  spec.terminate();
}

/// Fails in `receive` and in its first `post_restart`, and logs what its second one answers.
struct FailsToRestart {
  restarts: Arc<AtomicUsize>,
}

impl FailsToRestart {
  const SOURCE: &'static str = "TracingLoggerKernelCause";
}

impl Actor for FailsToRestart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Err(ActorError::custom("receive failed"))
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    if self.restarts.fetch_add(1, Ordering::SeqCst) == 0 {
      return Err(ActorError::custom(ActorKilledError::new("killed")));
    }
    let event = Error::with_failure_cause(reason, Self::SOURCE.to_owned(), 0, "restarted");
    context.system().event_stream().expect("the system runs").publish(event);
    Ok(())
  }
}

/// Restarts its child whatever it fails with.
struct AlwaysRestarts;

impl Actor for AlwaysRestarts {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let restarts = Arc::new(AtomicUsize::new(0));
    let child = context.actor_of(Props::new(move || FailsToRestart { restarts: Arc::clone(&restarts) }), "child")?;
    context.tell(&child, "fail");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(10).with_decider(|_child, _cause| Directive::Restart)
  }
}

/// An exception of the kernel below another one records no type name, and a line `Caused by: `
/// starts with its class all the same, as the one of `StdOutLogger` does.
#[test]
fn a_nested_exception_of_the_kernel_is_logged_with_its_class() {
  let (mut spec, capture) = start("TracingLoggerKernelCauses");
  let _parent = spec.system_mut().actor_of(Props::new(|| AlwaysRestarts));

  let logged = || {
    let events = capture.events(|event: &CapturedEvent| event.field("pekkoSource") == Some(FailsToRestart::SOURCE));
    events.last().and_then(|event| event.field("cause").map(String::from))
  };
  spec.await_cond(|| logged().is_some(), Duration::from_secs(5));
  let text = logged().expect("the error has a cause");
  let below: Vec<&str> = text.lines().skip(1).collect();
  assert_eq!(below, ["Caused by: ActorKilledException: killed"], "{text}");
  spec.terminate();
}
