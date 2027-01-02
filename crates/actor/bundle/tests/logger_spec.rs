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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala
//
// The original holds 11 cases, and the port keeps them all:
//   * "An actor system configured with multiple loggers must use several loggers"
//   * "A normally configured actor system must log messages to standard output"
//   * "A normally configured actor system must drain logger queue on system.terminate"
//   * "An actor system configured with the logging turned off must not log messages to standard
//     output"
//   * "Ticket 3671 must log message with given MDC values"
//   * "Ticket 3080 must format currentTimeMillis to a valid UTC String"
//   * "currentTimeMillisToUTCString must add trailing zeros"
//   * "currentTimeMillisToUTCString must not add trailing zeros"
//   * "StdOutLogger must format timestamp to with system default TimeZone"
//   * "StdOutLogger must include the cause message in the log message even exceptions with no stack
//     trace"
//   * "Ticket 3165 must not cause StackOverflowError"
// "Ticket 3671 must log message with given MDC values" builds `ActorWithMdc`
// with `Props::diagnostic`, the port's `DiagnosticActorLogging` mixin: the
// actor names its `mdc(currentMessage)`, and the library installs it on the
// actor's adapter before each message and clears it afterwards. `requestId` and
// `currentMsgLength` are the integers 1 to 4 and 22, as in the original, and an
// `MdcValue` keeps them apart from their text.
// Ticket 3165 also checks that the log event takes `bytes`, because the Java
// serializer steps back (`Serialization.scala:326-332`), and that it reaches a
// logger without a failed check.
//
// Five differences need a note:
//   * The original names its loggers and level in configuration text. The port passes the same
//     choices in `LoggersSetup` and `LoggingSettings` on `ActorSystemSetup`, which `ActorSystem`
//     starts automatically on boot.
//   * `system.log` is `LogPublisher::new` on the system's stream, which is the adapter Pekko's
//     `system.log` is.
//   * `Console.withOut` captures what the loggers print. The kernel has no standard output, so a
//     `StdOutLogger` is given its `println`; the port's `ConsoleOut` is a `StdOutLogger` whose
//     `println` keeps the line, and `TestLogger` prints each event it receives through it.
//   * `Console.out` is a shared line buffer. `SlowLogger` writes to it as `DefaultLogger` prints,
//     and the system's `EventSink` writes to it as the `StandardOutLogger` that
//     `LoggerMailbox.cleanUp` prints to. The manual executor runs nothing between the publishes and
//     `terminate`, so all three events are still queued when the logger stops, which is the backlog
//     the original's 500 ms sleep on "msg1" makes likely.
//   * `MyCause` of the original mixes in `NoStackTrace`. The port's `MyCause` implements the marker
//     trait, and `ActorError::no_stack_trace` keeps the mark. The case also checks the one-line form,
//     which tells the two ways of `Logging.stackTraceFor` (`Logging.scala:1165-1174`) apart, and a
//     second case checks it for an `AskTimeoutError`, a `NoStackTrace` of Pekko itself
//     (`AskSupport.scala:39`).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  sync::{Arc, Mutex},
  time::{Duration, SystemTime},
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::std_out::StdOutLogger;
use fraktor_actor_kernel::kernel::actor::logging::Debug;
use fraktor_actor_kernel::kernel::actor::logging::Error;
use fraktor_actor_kernel::kernel::actor::logging::EventSink;
use fraktor_actor_kernel::kernel::actor::logging::Info;
use fraktor_actor_kernel::kernel::actor::logging::InitializeLogger;
use fraktor_actor_kernel::kernel::actor::logging::LogClass;
use fraktor_actor_kernel::kernel::actor::logging::LogEvent;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use fraktor_actor_kernel::kernel::actor::logging::LoggerInitialized;
use fraktor_actor_kernel::kernel::actor::logging::LoggerSpec;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::logging::Mdc;
use fraktor_actor_kernel::kernel::actor::logging::MdcValue;
use fraktor_actor_kernel::kernel::actor::logging::Warning;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::DiagnosticActorLogging;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{StatusAskError, StatusReply};
use fraktor_actor_kernel::kernel::serialization::verification::SerializationCheckFailed;
use fraktor_actor_kernel::kernel::serialization::SerializationErrorKind;
use fraktor_actor_kernel::kernel::serialization::SerializationExtension;
use fraktor_actor_kernel::kernel::serialization::SerializationSettings;
use fraktor_actor_kernel::kernel::text::helpers::current_time_millis_to_utc_string;
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe};
use jiff::{civil::date, tz::TimeZone, Timestamp};

use core::any::{self, Any};
use core::{error, fmt};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;
use fraktor_actor_kernel::kernel::routing::AskTimeoutError;
const LOGGER_QUEUE: &str = "pekko.actor.mailbox.logger-queue";

#[derive(Clone)]
struct SetTarget {
  target: ActorRef,
  qualifier: i32,
}

fn as_log_event(message: &Message) -> Option<&dyn LogEvent> {
  if let Some(event) = message.downcast_ref::<Error>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Warning>() {
    return Some(event);
  }
  if let Some(event) = message.downcast_ref::<Info>() {
    return Some(event);
  }
  message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent)
}

struct TestLogger {
  qualifier: i32,
  target: Option<ActorRef>,
  out: ConsoleOut,
}

impl TestLogger {
  fn props(qualifier: i32, out: &ConsoleOut) -> Props {
    let out = out.clone();
    Props::new(move || TestLogger { qualifier, target: None, out: out.clone() })
  }
}

impl Actor for TestLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(initialize) = message.downcast_ref::<InitializeLogger>() {
      initialize.bus().subscribe(Some(context.self_ref()), EventClass::of::<SetTarget>());
      context.tell(&context.sender(), LoggerInitialized);
      return Ok(());
    }
    if let Some(set) = message.downcast_ref::<SetTarget>() {
      if set.qualifier == self.qualifier {
        self.target = Some(set.target.clone());
        context.tell(&set.target, String::from("OK"));
      }
      return Ok(());
    }
    let Some(event) = as_log_event(&message) else {
      return Ok(());
    };
    StdOutLogger::print(&self.out, event);
    if let Some(target) = self.target.clone() {
      if event.mdc().is_empty() {
        context.tell(&target, event.message().expect("the event carries a message").to_string());
      } else {
        context.tell(&target, message);
      }
    };
    Ok(())
  }
}

fn spec_with_test_loggers(
  name: &str,
  qualifiers: &[i32],
  level: LogLevel,
  out: &ConsoleOut,
) -> (FraktorSpec, EventStream) {
  let loggers: Vec<LoggerSpec> = qualifiers
    .iter()
    .map(|qualifier| LoggerSpec::for_actor::<TestLogger>(TestLogger::props(*qualifier, out)))
    .collect();
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(level))
    .and(LoggersSetup::defaults().with_loggers(loggers));
  let spec = FraktorSpec::with_setup(name, setup);
  let stream = spec.system().event_stream();
  (spec, stream)
}

fn set_target(stream: &EventStream, probe: &mut TestProbe, qualifier: i32) {
  stream.publish(SetTarget { target: probe.ref_handle(), qualifier });
  let reply = probe.expect_msg_type::<String>();
  assert_eq!(reply, "OK");
}

fn system_log(stream: &EventStream) -> LogPublisher {
  LogPublisher::new(stream, "LoggerSpec", LogClass::new(0))
}

#[test]
fn an_actor_system_configured_with_multiple_loggers_must_use_several_loggers() {
  let (mut spec, stream) =
    spec_with_test_loggers("multipleLoggers", &[1, 2], LogLevel::Warning, &ConsoleOut::default());
  let mut probe1 = TestProbe::new(spec.system_mut());
  let mut probe2 = TestProbe::new(spec.system_mut());
  set_target(&stream, &mut probe1, 1);
  set_target(&stream, &mut probe2, 2);

  system_log(&stream).log::<&str>(LogLevel::Warning, "log it", &[]);
  assert_eq!(probe1.expect_msg_type::<String>(), "log it");
  assert_eq!(probe2.expect_msg_type::<String>(), "log it");
  spec.terminate();
}

struct ActorWithMdc {
  log: LogPublisher,
  req_id: i32,
}

impl Actor for ActorWithMdc {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.log.log::<&str>(LogLevel::Warning, text, &[]);
    };
    Ok(())
  }
}

impl DiagnosticActorLogging for ActorWithMdc {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }

  fn mdc(&mut self, current_message: &Message) -> Mdc {
    self.req_id += 1;
    let mut mdc = Mdc::new();
    mdc.insert(String::from("requestId"), MdcValue::from(self.req_id));
    let cmim = "Current Message in MDC";
    if current_message.downcast_ref::<&'static str>() == Some(&cmim) {
      mdc.insert(String::from("currentMsg"), MdcValue::from(cmim));
      mdc.insert(String::from("currentMsgLength"), MdcValue::from(i32::try_from(cmim.len()).unwrap()));
    }
    mdc
  }
}

fn expect_warning_with_mdc(probe: &mut TestProbe, text: &str, expected: &[(&str, MdcValue)]) {
  let warning = probe.expect_msg_type::<Warning>();
  let expected: Mdc = expected.iter().map(|(key, value)| (String::from(*key), value.clone())).collect();
  assert_eq!((warning.message().expect("the event carries a message"), warning.mdc()), (text, &expected));
}

#[test]
fn ticket_3671_must_log_message_with_given_mdc_values() {
  let (mut spec, stream) = spec_with_test_loggers("ticket-3671", &[1], LogLevel::Warning, &ConsoleOut::default());
  let mut probe = TestProbe::new(spec.system_mut());
  set_target(&stream, &mut probe, 1);

  let actor = spec.system_mut().actor_of(Props::diagnostic(|log| ActorWithMdc { log, req_id: 0 }));

  let sender = spec.system().dead_letters();
  actor.tell("Processing new Request", sender.clone());
  expect_warning_with_mdc(&mut probe, "Processing new Request", &[("requestId", MdcValue::from(1_i32))]);

  actor.tell("Processing another Request", sender.clone());
  expect_warning_with_mdc(&mut probe, "Processing another Request", &[("requestId", MdcValue::from(2_i32))]);

  actor.tell("Current Message in MDC", sender.clone());
  expect_warning_with_mdc(
    &mut probe,
    "Current Message in MDC",
    &[
      ("requestId", MdcValue::from(3_i32)),
      ("currentMsg", MdcValue::from("Current Message in MDC")),
      ("currentMsgLength", MdcValue::from(22_i32)),
    ],
  );

  actor.tell("Current Message removed from MDC", sender);
  expect_warning_with_mdc(&mut probe, "Current Message removed from MDC", &[("requestId", MdcValue::from(4_i32))]);
  spec.terminate();
}

#[derive(Clone, Default)]
struct ConsoleOut(Arc<Mutex<Vec<String>>>);

impl ConsoleOut {
  fn lines(&self) -> Vec<String> {
    self.0.lock().unwrap().clone()
  }
}

impl StdOutLogger for ConsoleOut {
  fn println(&self, line: &str) {
    self.0.lock().unwrap().push(line.to_owned());
  }
}

impl EventSink for ConsoleOut {
  fn publish(&self, event: &dyn LogEvent) {
    StdOutLogger::print(self, event);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct SlowLogger {
  out: ConsoleOut,
}

impl Actor for SlowLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
      return Ok(());
    }
    if let Some(event) = as_log_event(&message) {
      StdOutLogger::print(&self.out, event);
    };
    Ok(())
  }
}

#[test]
fn a_normally_configured_actor_system_must_drain_logger_queue_on_system_terminate() {
  let out = ConsoleOut::default();
  let logger_props = Props::new({
    let out = out.clone();
    move || SlowLogger { out: out.clone() }
  })
  .with_mailbox(LOGGER_QUEUE);
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Error))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::for_actor::<SlowLogger>(logger_props)]));
  let mut spec = FraktorSpec::with_setup("defaultLogger", setup);
  spec.system().set_event_sink(Arc::new(out.clone()));
  let stream = spec.system().event_stream();

  let log = system_log(&stream);
  for text in ["msg1", "msg2", "msg3"] {
    log.log::<&str>(LogLevel::Error, text, &[]);
  }
  spec.terminate();
  assert!(spec.system().is_terminated());

  let lines = out.lines();
  assert_eq!(lines.len(), 3, "{lines:?}");
  assert!(lines.first().is_some_and(|line| line.contains("msg1")), "{lines:?}");
  assert!(lines.last().is_some_and(|line| line.contains("msg3")), "{lines:?}");
}

/// Starts a system whose `TestLogger` listens at `level`, logs an error
/// through `system.log`, and returns what the logger printed.
///
/// Mirrors `createSystemAndLogToBuffer`.
fn create_system_and_log_to_buffer(name: &str, level: LogLevel, should_log: bool) -> ConsoleOut {
  let out = ConsoleOut::default();
  let (mut spec, stream) = spec_with_test_loggers(name, &[1], level, &out);
  let mut probe = TestProbe::new(spec.system_mut());
  set_target(&stream, &mut probe, 1);

  system_log(&stream).log::<&str>(LogLevel::Error, "Danger! Danger!", &[]);
  if should_log {
    probe.fish_for_message(Duration::from_secs(3), |message| {
      message.downcast_ref::<String>().is_some_and(|text| text == "Danger! Danger!")
    });
  } else {
    probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(500)));
  }
  spec.terminate();
  out
}

#[test]
fn a_normally_configured_actor_system_must_log_messages_to_standard_output() {
  let out = create_system_and_log_to_buffer("defaultLogger", LogLevel::Debug, true);
  assert!(!out.lines().is_empty());
}

#[test]
fn an_actor_system_configured_with_the_logging_turned_off_must_not_log_messages_to_standard_output() {
  let out = create_system_and_log_to_buffer("noLogging", LogLevel::Off, false);
  assert_eq!(out.lines(), Vec::<String>::new());
}

#[test]
fn std_out_logger_must_format_timestamp_to_with_system_default_time_zone() {
  let log = ConsoleOut::default();
  let event = Info::new(String::from("test"), 0, "test");
  let millis = event.timestamp().expect("the standard library host has a wall clock");
  // This was the format in Akka 2.4 and earlier.
  let expected = Timestamp::from_millisecond(millis)
    .unwrap()
    .to_zoned_datetime(TimeZone::system())
    .strftime("%m/%d/%Y %H:%M:%S%.3f")
    .to_string();
  assert_eq!(log.timestamp(&event), expected);
}

/// `class MyCause(msg: String) extends RuntimeException(msg) with NoStackTrace`
/// (`LoggerSpec.scala:331`).
#[derive(Debug)]
struct MyCause(&'static str);

impl fmt::Display for MyCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl error::Error for MyCause {}

impl NoStackTrace for MyCause {}

/// Logs `cause` with a `StdOutLogger`, and checks that its class and message
/// stand on the line of the event.
///
/// `stackTraceFor` writes ` (<class>: <message>)` on the same line for a
/// `NoStackTrace` (Logging.scala:1167).
fn check_logged_on_one_line(cause: ActorError, class: &str, cause_message: &str) {
  let log = ConsoleOut::default();
  let cause = FailureCause::from_actor_error(cause);
  log.error(&Error::with_failure_cause(&cause, String::from("source"), 0, "message"));
  let printed = log.lines().concat();
  assert!(printed.contains(cause_message), "{printed}");
  assert_eq!(printed.lines().count(), 1, "{printed}");
  assert!(printed.ends_with(&format!(" message ({class}: {cause_message})")), "{printed}");
}

#[test]
fn std_out_logger_must_include_the_cause_message_in_the_log_message_even_exceptions_with_no_stack_trace() {
  let cause_message = "Some details about the exact cause";
  let cause = ActorError::no_stack_trace(MyCause(cause_message));
  check_logged_on_one_line(cause, any::type_name::<MyCause>(), cause_message);
}

#[test]
fn std_out_logger_must_include_the_cause_message_of_a_no_stack_trace_of_pekko_itself() {
  let cause_message = "Some details about the exact cause";
  let cause = ActorError::custom(AskTimeoutError::new(cause_message));
  check_logged_on_one_line(cause, any::type_name::<AskTimeoutError>(), cause_message);
}

/// A text error of a `StatusReply` is an `ErrorMessage`, which mixes in `NoStackTrace`
/// (`StatusReply.scala:182-184`). An actor passes it on with `?` in the shared pointer of the
/// reply, or in the `StatusAskError` of an ask.
#[test]
fn std_out_logger_must_include_the_cause_message_of_a_status_reply_that_an_actor_passes_on() {
  fn passed_on<E: error::Error + Send + Sync + 'static>(error: E) -> ActorError {
    let pass_on = || -> Result<(), ActorError> { Ok(Err(error)?) };
    pass_on().expect_err("the error is passed on")
  }

  let cause_message = "Some details about the exact cause";
  let failed = || StatusReply::<Message>::error_message(cause_message).into_result().expect_err("a failed reply");
  check_logged_on_one_line(passed_on(failed()), any::type_name_of_val(&failed()), cause_message);
  check_logged_on_one_line(
    passed_on(StatusAskError::Reply(failed())),
    any::type_name::<StatusAskError>(),
    cause_message,
  );
}

#[test]
fn ticket_3080_must_format_current_time_millis_to_a_valid_utc_string() {
  let timestamp = Timestamp::try_from(SystemTime::now()).unwrap();
  let expected = timestamp.strftime("%H:%M:%S%.3fUTC").to_string();
  assert_eq!(current_time_millis_to_utc_string(timestamp.as_millisecond()), expected);
}

#[test]
fn current_time_millis_to_utc_string_must_add_trailing_zeros() {
  let timestamp = TimeZone::UTC.to_timestamp(date(2019, 5, 5).at(0, 0, 0, 0)).unwrap();
  assert_eq!(current_time_millis_to_utc_string(timestamp.as_millisecond()), "00:00:00.000UTC");
}

#[test]
fn current_time_millis_to_utc_string_must_not_add_trailing_zeros() {
  let timestamp = TimeZone::UTC.to_timestamp(date(2019, 5, 5).at(23, 59, 59, 999_000_000)).unwrap();
  assert_eq!(current_time_millis_to_utc_string(timestamp.as_millisecond()), "23:59:59.999UTC");
}

#[test]
fn ticket_3165_serialize_messages_and_dual_entry_serialization_of_log_event_must_not_cause_a_stack_overflow() {
  let settings = SerializationSettings::default()
    .with_serialize_messages(true)
    .with_no_verification_prefixes(&[])
    .with_binding("org.apache.pekko.event.Logging$LogEvent", "bytes")
    .with_binding("java.io.Serializable", "java");
  let mut spec = FraktorSpec::with_setup("foo", ActorSystemSetup::empty().with_setup(settings));
  let filters = [
    EventFilter::warning().start("logged").with_occurrences(1),
    EventFilter::of::<SerializationCheckFailed>().with_occurrences(0),
  ];
  spec.filter_events(&filters, |spec| {
    let serialization = spec.system().extension(&SerializationExtension).expect("the system started");
    let refused = serialization.serialize(&Message::new(Warning::new(String::from("foo"), 0, "message"))).unwrap_err();
    assert_eq!(refused.kind(), SerializationErrorKind::IllegalArgument, "the binding of the log events is `bytes`");
    spec.system().event_stream().publish(Warning::new(String::from("foo"), 0, "logged"));
  });
  spec.terminate();
}
