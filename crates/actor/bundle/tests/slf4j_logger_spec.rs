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

//! Port of Pekko's `Slf4jLoggerSpec` to `TracingLogger`.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala
//
// The original holds 14 cases and checks the lines logback writes through a
// pattern in logback-test.xml. The port starts `TracingLogger` as the
// system's logger and checks the `tracing` events a global subscriber
// receives: the level, the target (logback's `logger=`) and the fields
// (logback's `%X{...}`, `msg=` and `marker=`). It keeps eight cases:
//   * "log error with stackTrace"
//   * "log info with parameters"
//   * "log info with marker"
//   * "log info with marker and properties"
//   * "put custom MDC values when specified"
//   * "support null marker"
//   * "Support null values in custom MDC"
//   * "include actorSystem name in sourceActorSystem"
// Pekko's `null` marker is an event without a marker here, and its `null`
// MDC value is `None`, which the logger writes as `null` as `String.valueOf`
// does. The first, second, fifth and seventh also match `sourceThread` (and
// `pekkoTimestamp`) as in the original. The first also matches the stack trace
// lines of the cause, which a Rust cause does not have; the cause is matched as
// `<name>: <message>`, the line a `Throwable` starts with.
//
// The other six are not ported here (docs/design/issue-1219-tracing-logger.md):
//   * "log info with slf4j marker", "log info with slf4j marker and MDC": SLF4J's `Marker`, which
//     holds child markers, has no counterpart.
//   * The four cases on `Logging(system, ...)` and `Logging(eventStream, ...)` need the log source
//     that `LogSource` derives, which the library lacks.
//
// The original names its loggers and level in configuration text; the port
// passes the same choices in `LoggersSetup` and `LoggingSettings` on
// `ActorSystemSetup`, which `ActorSystem` starts automatically on boot.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
mod support {
  mod captured_event;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use tracing_capture::TracingCapture;
}

use std::{any::type_name, fmt, num::NonZeroUsize, sync::Arc, time::Duration};

use fraktor_actor::adaptor::{ChannelBoundary, TracingLogger};
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterLogLimit;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSettings;
use fraktor_actor_kernel::kernel::actor::logging::marker::LogMarkerAdapter;
use fraktor_actor_kernel::kernel::actor::logging::LogClass;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LogMarker;
use fraktor_actor_kernel::kernel::actor::logging::LogPublisher;
use fraktor_actor_kernel::kernel::actor::logging::LoggerSpec;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::logging::Mdc;
use fraktor_actor_kernel::kernel::actor::logging::MdcValue;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::DiagnosticActorLogging;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::dispatch::Throughput;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestKit;
use support::{CapturedEvent, TracingCapture};
use tracing_core::metadata::Level;

struct RuntimeException(&'static str);

impl fmt::Debug for RuntimeException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("RuntimeException")
  }
}

impl fmt::Display for RuntimeException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

#[derive(Clone)]
struct Fail(&'static str);

#[derive(Clone)]
struct WithParameters(&'static str, i32, i32);

#[derive(Clone)]
struct StringWithMdc(&'static str, Mdc);

#[derive(Clone)]
struct StringWithoutMarker(&'static str);

struct LogProducer {
  log: LogPublisher,
}

impl Actor for LogProducer {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Fail(text)) = message.downcast_ref::<Fail>() {
      self.log.error::<_, &str>(Arc::new(RuntimeException(text)), text, &[]);
    } else if let Some(WithParameters(template, x, y)) = message.downcast_ref::<WithParameters>() {
      self.log.log(LogLevel::Info, template, &[x, y]);
    } else if let Some(StringWithoutMarker(text)) = message.downcast_ref::<StringWithoutMarker>() {
      self.log.log::<&str>(LogLevel::Info, text, &[]);
    } else if let Some(StringWithMdc(text, mdc)) = message.downcast_ref::<StringWithMdc>() {
      self.log.set_mdc(Some(mdc));
      self.log.log::<&str>(LogLevel::Info, text, &[]);
      self.log.clear_mdc();
    };
    Ok(())
  }
}

impl DiagnosticActorLogging for LogProducer {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}

fn start(system_name: &str) -> (TestKit, EventStream, &'static TracingCapture) {
  let capture = TracingCapture::install();
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("non-zero thread count"))),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Info))
    .and(
      LoggersSetup::defaults()
        .with_loggers(vec![LoggerSpec::for_actor::<TracingLogger>(Props::new(TracingLogger::new))]),
    );
  let system = ActorSystem::with_setup(system_name, Arc::new(ChannelBoundary::new()), setup);
  let stream = system.event_stream();
  (TestKit::new(system), stream, capture)
}

fn log_producer(spec: &mut TestKit) -> ActorRef {
  spec
    .system_mut()
    .actor_of_named(Props::diagnostic(|log| LogProducer { log }), "logProducer")
    .expect("the name is free")
}

fn await_event(spec: &mut TestKit, capture: &TracingCapture, pick: impl Fn(&CapturedEvent) -> bool) -> CapturedEvent {
  spec.await_cond(|| !capture.events(&pick).is_empty(), Duration::from_secs(5));
  capture.events(&pick).remove(0)
}

fn of_system<'a>(system_name: &'a str, message: &'a str) -> impl Fn(&CapturedEvent) -> bool + 'a {
  move |event| event.field("sourceActorSystem") == Some(system_name) && event.field("message") == Some(message)
}

fn assert_source_thread(event: &CapturedEvent, system_name: &str) {
  let thread = event.field("sourceThread").expect("event carries sourceThread");
  let prefix = format!("{system_name}-pekko.actor.default-dispatcher-");
  let suffix = thread.strip_prefix(&prefix).unwrap_or_else(|| panic!("unexpected sourceThread: {thread}"));
  assert!(
    !suffix.is_empty() && !suffix.starts_with('0') && suffix.bytes().all(|b| b.is_ascii_digit()),
    "unexpected dispatcher thread suffix in sourceThread: {thread}",
  );
}

fn assert_pekko_timestamp(event: &CapturedEvent) {
  let ts = event.field("pekkoTimestamp").expect("event carries pekkoTimestamp");
  let bytes = ts.as_bytes();
  let valid = bytes.len() == 15
    && bytes[0].is_ascii_digit()
    && bytes[1].is_ascii_digit()
    && bytes[2] == b':'
    && bytes[3].is_ascii_digit()
    && bytes[4].is_ascii_digit()
    && bytes[5] == b':'
    && bytes[6].is_ascii_digit()
    && bytes[7].is_ascii_digit()
    && bytes[8] == b'.'
    && bytes[9].is_ascii_digit()
    && bytes[10].is_ascii_digit()
    && bytes[11].is_ascii_digit()
    && &bytes[12..] == b"UTC";
  assert!(valid, "unexpected pekkoTimestamp format: {ts}");
}

#[test]
fn slf4j_logger_must_log_error_with_stack_trace() {
  const SYSTEM: &str = "Slf4jLoggerSpecError";
  let (mut spec, _stream, capture) = start(SYSTEM);
  let producer = log_producer(&mut spec);

  producer.tell(Fail("Simulated error"), spec.system().dead_letters());

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "Simulated error"));
  assert_eq!(event.field("pekkoSource"), Some("fraktor://Slf4jLoggerSpecError/user/logProducer"));
  assert_eq!(event.field("pekkoAddress"), Some("fraktor://Slf4jLoggerSpecError"));
  assert_eq!(event.field("pekkoUid"), Some(spec.system().uid().to_string().as_str()));
  assert_source_thread(&event, SYSTEM);
  assert_pekko_timestamp(&event);
  assert_eq!(event.level, Level::ERROR);
  assert_eq!(event.target, type_name::<LogProducer>());
  assert_eq!(event.field("cause"), Some("RuntimeException: Simulated error"));
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_log_info_with_parameters() {
  const SYSTEM: &str = "Slf4jLoggerSpecParameters";
  let (mut spec, _stream, capture) = start(SYSTEM);
  let producer = log_producer(&mut spec);

  producer.tell(WithParameters("test x={} y={}", 3, 17), spec.system().dead_letters());

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "test x=3 y=17"));
  assert_eq!(
    event.names(),
    ["message", "pekkoAddress", "pekkoSource", "pekkoTimestamp", "pekkoUid", "sourceActorSystem", "sourceThread"]
  );
  assert_eq!(event.field("pekkoSource"), Some("fraktor://Slf4jLoggerSpecParameters/user/logProducer"));
  assert_eq!(event.field("pekkoAddress"), Some("fraktor://Slf4jLoggerSpecParameters"));
  assert_source_thread(&event, SYSTEM);
  assert_pekko_timestamp(&event);
  assert_eq!(event.level, Level::INFO);
  assert_eq!(event.target, type_name::<LogProducer>());
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_log_info_with_marker() {
  const SYSTEM: &str = "Slf4jLoggerSpecMarker";
  let (mut spec, stream, capture) = start(SYSTEM);

  LogMarkerAdapter::new(stream, "pekko://Slf4jLoggerSpecMarker/user/logProducer", LogClass::new(0))
    .info(LogMarker::security(), "security-wise interesting message");

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "security-wise interesting message"));
  assert_eq!(event.field("marker"), Some("SECURITY"));
  // `Security` has no properties, so the event has no field besides these.
  assert_eq!(
    event.names(),
    [
      "message",
      "marker",
      "pekkoAddress",
      "pekkoSource",
      "pekkoTimestamp",
      "pekkoUid",
      "sourceActorSystem",
      "sourceThread"
    ]
  );
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_log_info_with_marker_and_properties() {
  const SYSTEM: &str = "Slf4jLoggerSpecMarkerProperties";
  let (mut spec, stream, capture) = start(SYSTEM);
  let mut properties = Mdc::new();
  properties.insert(String::from("p1"), MdcValue::from(1_i32));
  properties.insert(String::from("p2"), MdcValue::from("B"));

  LogMarkerAdapter::new(stream, "pekko://Slf4jLoggerSpecMarkerProperties/user/logProducer", LogClass::new(0))
    .info(LogMarker::with_properties("testMarker", properties), "interesting message");

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "interesting message"));
  assert_eq!(event.field("marker"), Some("testMarker"));
  assert_eq!(event.field("p1"), Some("1"));
  assert_eq!(event.field("p2"), Some("B"));
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_put_custom_mdc_values_when_specified() {
  const SYSTEM: &str = "Slf4jLoggerSpecMdc";
  let (mut spec, _stream, capture) = start(SYSTEM);
  let producer = log_producer(&mut spec);
  let mut mdc = Mdc::new();
  mdc.insert(String::from("ticketNumber"), MdcValue::from(3671_i32));
  mdc.insert(String::from("ticketDesc"), MdcValue::from("Custom MDC Values"));

  producer.tell(StringWithMdc("Message with custom MDC values", mdc), spec.system().dead_letters());

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "Message with custom MDC values"));
  assert_eq!(event.field("pekkoSource"), Some("fraktor://Slf4jLoggerSpecMdc/user/logProducer"));
  assert_source_thread(&event, SYSTEM);
  assert_pekko_timestamp(&event);
  assert_eq!(event.level, Level::INFO);
  assert_eq!(event.target, type_name::<LogProducer>());
  assert_eq!(event.field("ticketDesc"), Some("Custom MDC Values"));
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_include_actor_system_name_in_source_actor_system() {
  const SOURCE: &str = "Slf4jLoggerSpec$MyLogSource";
  let (mut spec, stream, capture) = start("Slf4jLoggerSpec");

  LogPublisher::new(&stream, SOURCE, LogClass::new(0)).log::<&str>(LogLevel::Info, "test", &[]);

  let event = await_event(&mut spec, capture, |event| {
    event.field("pekkoSource") == Some(SOURCE) && event.field("message") == Some("test")
  });
  assert_eq!(event.field("sourceActorSystem"), Some("Slf4jLoggerSpec"));
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_support_null_marker() {
  const SYSTEM: &str = "Slf4jLoggerSpecNullMarker";
  let (mut spec, _stream, capture) = start(SYSTEM);
  let producer = log_producer(&mut spec);

  producer.tell(StringWithoutMarker("security-wise interesting message"), spec.system().dead_letters());

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "security-wise interesting message"));
  assert_eq!(event.field("marker"), None);
  spec.system_mut().terminate();
}

#[test]
fn slf4j_logger_must_support_null_values_in_custom_mdc() {
  const SYSTEM: &str = "Slf4jLoggerSpecNullMdc";
  let (mut spec, _stream, capture) = start(SYSTEM);
  let producer = log_producer(&mut spec);
  let mut mdc = Mdc::new();
  mdc.insert(String::from("ticketNumber"), MdcValue::from(3671_i32));
  mdc.insert(String::from("ticketDesc"), MdcValue::new(None::<String>));

  producer.tell(StringWithMdc("Message with null custom MDC values", mdc), spec.system().dead_letters());

  let event = await_event(&mut spec, capture, of_system(SYSTEM, "Message with null custom MDC values"));
  assert_eq!(event.field("pekkoSource"), Some("fraktor://Slf4jLoggerSpecNullMdc/user/logProducer"));
  assert_source_thread(&event, SYSTEM);
  assert_pekko_timestamp(&event);
  assert_eq!(event.level, Level::INFO);
  assert_eq!(event.target, type_name::<LogProducer>());
  assert_eq!(event.field("ticketDesc"), Some("null"));
  spec.system_mut().terminate();
}

// The marker of a dead letter (#1354): `DeadLetterListener` publishes an `Info`
// with the marker `pekkoDeadLetter` and its property `pekkoMessageClass`
// (`ActorLogMarker.deadLetter`), and `Slf4jLogger.scala:137-143` puts every
// property of the marker in the MDC, so the property is a field next to
// `marker`. Not a case of the original.
#[derive(Clone)]
struct MarkerPropertyDeadLetterPayload;

#[test]
fn slf4j_logger_must_emit_marker_properties_as_fields() {
  const SYSTEM: &str = "Slf4jLoggerSpecMarkerProps";
  let (mut spec, _stream, capture) = start(SYSTEM);
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));

  let dead_letters = spec.system().dead_letters();
  dead_letters.tell(MarkerPropertyDeadLetterPayload, dead_letters.clone());

  let event = await_event(&mut spec, capture, |event| {
    event.field("sourceActorSystem") == Some(SYSTEM) && event.field("marker") == Some("pekkoDeadLetter")
  });
  assert_eq!(event.field("pekkoMessageClass"), Some(type_name::<MarkerPropertyDeadLetterPayload>()));
  spec.system_mut().terminate();
}
