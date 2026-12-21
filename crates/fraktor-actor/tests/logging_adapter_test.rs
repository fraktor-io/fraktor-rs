// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Checked against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f): the upstream test
// file changes only by 4d942a0ca7 #3088, ec27d6dd8c #2724, 00b0a99278 #2081; the cases and their
// inputs are unchanged.
// The record is docs/baseline/pekko-v2.0.0-migration/batch-3.md.
//
// Ported from Pekko commit 9a54d1294c3ac7821bbed3c940769c3d5027d1ff:
//   actor-tests/src/test/java/org/apache/pekko/event/LoggingAdapterTest.java
//   actor-tests/src/test/java/org/apache/pekko/event/ActorWithMDC.java
//
// The original holds one suite, `LoggingAdapterTest`, with four cases. The port
// keeps all four cases one for one and keeps the original case names as the
// function names. The three delivery cases subscribe a `TestProbe` to
// `LogEvent` on the system event stream and read back concrete events.
//
// The port takes the logger the original gets from the logging adapter from
// this crate's logger and its events:
//   * a logger built from an event stream, a log source and a log class,
//     mirroring `Logging.getLogger(system, this)`, that publishes a formatted
//     event at one level through a single entry `log(level, message, args)`,
//     that has one cause-carrying entry `error(cause, message, args)`, and that
//     holds a diagnostic context through `set_mdc` / `clear_mdc`, mirroring
//     `DiagnosticLoggingAdapter`. The logger is `Send + Sync`, because an actor
//     is started from a `Props` factory that is `Send + Sync` and holds it;
//   * an error event that exposes the cause that the logger published, so the
//     ported cause case can compare the received cause with the sent one through
//     `Arc::ptr_eq`, mirroring `LogEventWithCause.cause()` and the original's
//     `assertSame`.
// The port asks for them by name (`LogPublisher`, `LogPublisher::log`,
// `LogPublisher::error`, `LogPublisher::set_mdc`, `LogPublisher::clear_mdc`,
// `Error::cause`). The milestone names the logger `LogPublisher` rather than
// carrying the original's `LoggingAdapter`, because the product does not use the
// adapter name.
//
// The original `LoggingAdapter` mixes arity overloads (`error(message)` and
// `error(template, arg)`). Rust has no same-name arity overloads, so the port
// uses one signature for every level and every argument count: the level is the
// first argument, the template the second, and a slice of Display values the
// third. The numeric case passes an i32 array directly. The heterogeneous case
// passes an array of Display references. An empty slice gives a plain message.
// The cause-carrying entry publishes Error events.
//
// Differences from the original that need a note:
//   * The original reads the MDC with `log.getMDC().toString()`, which renders
//     a Scala map as `{messageLength=8}` and an empty map as `{}`. The port
//     keeps the MDC as a `BTreeMap`, so it compares the map itself: an empty
//     map is `Mdc::new()`, and a non-empty one holds `messageLength` as its one
//     entry. Pekko stores the `Int` length, and so does the port: the value is
//     an `MdcValue` holding the integers `8`, `9`, `9` and `29` (#701).
//   * The original passes the `Date` and the `UUID` and expects their
//     `toString()`. The port passes values whose `Display` is the text the
//     original reads; it keeps the argument types distinct (a string, a time
//     text that stands in for the `Date`, and an identifier text that stands in
//     for the `UUID`) so the case still sends a heterogeneous array rather than
//     an array of strings, and it uses fixed values instead of the clock and
//     the random generator.
//   * The original's `LoggingAdapterTest.class` is a Java class object; the port
//     passes its name as the log source and does not assert on the log class,
//     which no case of the original reads.

use core::{fmt, time::Duration};

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::{
  empty_mdc, Debug, Error, Info, LogClass, LogEvent, LogLevel, LogPublisher, Mdc, MdcValue, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

// The original passes `this.getClass` as the log source; the port keeps the
// suite's fully qualified name, the same name the marker logging milestone uses
// for its suite.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_CLASS: &str = "org.apache.pekko.event.LoggingAdapterTest";

/// The system of `LoggingAdapterTest.java:39`, made with `pekko.loglevel = DEBUG`.
fn debug_spec(name: &str) -> FraktorSpec {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Debug));
  FraktorSpec::with_setup(name, setup)
}

// The original's `IllegalStateException` with the stack trace suppressed. The
// port keeps distinct `Debug` and `Display` texts so the case can tell what the
// event keeps as the cause name from what it keeps as the cause message.
struct IllegalStateException {
  message: String,
}

impl IllegalStateException {
  const NAME: &'static str = "IllegalStateException";

  fn new(message: &str) -> Self {
    Self { message: message.to_string() }
  }
}

impl fmt::Debug for IllegalStateException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", IllegalStateException::NAME)
  }
}

impl fmt::Display for IllegalStateException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", self.message)
  }
}

// The original passes `new Exception()` to the old `Error` constructor. A plain
// `Exception` has no message, so the only fact the event reads is the class
// name, which the port keeps through `Debug`. The type has no `Display`, which
// keeps the case on the existing `Error::with_cause` bound.
struct PlainException;

impl PlainException {
  const NAME: &'static str = "Exception";
}

impl fmt::Debug for PlainException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", PlainException::NAME)
  }
}

// The original's `java.util.Date` argument. It stands in for `new Date()`, or,
// on Java 9 and later, for the `StringBuilder`-based `toString` the original
// reads; the case only needs a value whose `Display` is the text it expects, so
// the port keeps the text fixed and does not read the clock.
struct JavaDate;

impl fmt::Display for JavaDate {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Sun Feb 10 16:02:20 UTC 2019")
  }
}

// The original's `java.util.UUID` argument. It stands in for
// `UUID.randomUUID()`; the case only reads the identifier's `toString`, so the
// port keeps the text fixed.
struct JavaUuid;

impl fmt::Display for JavaUuid {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "4192af46-487c-4132-84e8-87890cbb00a6")
  }
}

// "LoggingAdapterTest" must { "mustFormatMessage" in { ... } }
#[test]
fn must_format_message() {
  let mut spec = debug_spec("LoggingAdapterTest");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  // `system.getEventStream().subscribe(getRef(), LogEvent.class)`.
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<dyn LogEvent>()));
  let log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(0));

  // `log.error("One arg message: {}", "the arg")`
  log.log(LogLevel::Error, "One arg message: {}", &[&"the arg"]);
  spec.system_mut().run_until_idle();
  let error: Error = probe.expect_msg_type();
  assert_eq!(error.level(), LogLevel::Error);
  assert_eq!(error.message(), Some("One arg message: the arg"));
  assert_eq!(error.mdc(), &empty_mdc());

  // `log.error(cause, "Two args message: {}, {}", "an arg", "another arg")`
  let cause = Arc::new(IllegalStateException::new("This state is illegal"));
  log.error(cause.clone(), "Two args message: {}, {}", &[&"an arg", &"another arg"]);
  spec.system_mut().run_until_idle();
  let error: Error = probe.expect_msg_type();
  assert_eq!(error.level(), LogLevel::Error);
  assert_eq!(error.message(), Some("Two args message: an arg, another arg"));
  assert_eq!(error.mdc(), &empty_mdc());
  // `assertSame(cause, causedEvent.cause())`: the delivered event carries the
  // cause the case sent, not a copy of its name or its text.
  let received_cause = error.cause().expect("the error carries the cause the call sent");
  let received_cause = received_cause.downcast::<IllegalStateException>().expect("the cause keeps its type");
  assert!(Arc::ptr_eq(&cause, &received_cause), "the delivered cause is the sent cause");

  // `int[] primitiveArgs = {10, 20, 30}; log.warning(..., primitiveArgs)`
  let primitive_args = [10_i32, 20, 30];
  log.log(LogLevel::Warning, "Args as array of primitives: {}, {}, {}", &primitive_args);
  spec.system_mut().run_until_idle();
  let warning: Warning = probe.expect_msg_type();
  assert_eq!(warning.level(), LogLevel::Warning);
  assert_eq!(warning.message(), Some("Args as array of primitives: 10, 20, 30"));
  assert_eq!(warning.mdc(), &empty_mdc());

  // `Object[] objArgs = {"A String", now, uuid}; log.info(..., objArgs)`
  let object_args: [&dyn fmt::Display; 3] = [&"A String", &JavaDate, &JavaUuid];
  log.log(LogLevel::Info, "Args as array of objects: {}, {}, {}", &object_args);
  spec.system_mut().run_until_idle();
  let info: Info = probe.expect_msg_type();
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(
    info.message(),
    Some("Args as array of objects: A String, Sun Feb 10 16:02:20 UTC 2019, 4192af46-487c-4132-84e8-87890cbb00a6")
  );
  assert_eq!(info.mdc(), &empty_mdc());

  // `log.debug("Four args message: {}, {}, {}, {}", 1, 2, 3, 4)`
  log.log(LogLevel::Debug, "Four args message: {}, {}, {}, {}", &[&1, &2, &3, &4]);
  spec.system_mut().run_until_idle();
  let debug: Debug = probe.expect_msg_type();
  assert_eq!(debug.level(), LogLevel::Debug);
  assert_eq!(debug.message(), Some("Four args message: 1, 2, 3, 4"));
  assert_eq!(debug.mdc(), &empty_mdc());

  spec.terminate();
}

// Original: `ActorWithMDC.Log(level, message)`.
struct Log {
  level: LogLevel,
  message: String,
}

impl Log {
  fn new(level: LogLevel, message: &str) -> Self {
    Self { level, message: message.to_string() }
  }
}

// Returns the MDC the actor sets for a message whose length is `length`, which
// is the one-entry map Pekko renders as `{messageLength=<length>}`. The
// original puts the `int` that `String.length()` returns, so the value is an
// integer, not its text.
fn length_mdc(length: i32) -> Mdc {
  let mut mdc = Mdc::new();
  mdc.insert("messageLength".to_string(), MdcValue::from(length));
  mdc
}

// Original: `LoggingAdapterTest.ActorWithMDC`. The actor keeps one adapter and
// sets the MDC for each message before it logs, then clears it. The port keeps
// the same decisions: a message that starts with "No MDC" sets an explicit
// empty context, "Null MDC" passes the missing context, and every other message
// records its length; then the actor logs and clears so the next message starts
// empty.
//
// The original reaches two distinct adapter states from its two branches:
// `setMDC(Collections.emptyMap())` for "No MDC" and `setMDC(null)` for "Null
// MDC". The port keeps the same two inputs distinct at the adapter entry: the
// explicit empty context is a present map with no entry, and the missing
// context is `None`. Both must publish an event whose MDC is empty, but the
// case drives them through two different inputs.
//
// The actor is started from `Props` exactly as the original starts
// `system.actorOf(Props.create(ActorWithMDC.class))`. The `Props` factory is
// `Send + Sync`, so it captures a cloned adapter; the adapter is `Send + Sync`
// because it holds a sendable publish handle rather than the event stream
// itself. The actor keeps that adapter across messages and logs through it.
struct ActorWithMdc {
  adapter: LogPublisher,
}

impl ActorWithMdc {
  fn new(adapter: LogPublisher) -> Self {
    Self { adapter }
  }
}

impl Actor for ActorWithMdc {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(log) = message.downcast_ref::<Log>() else {
      return Ok(());
    };
    if log.message.starts_with("No MDC") {
      // `Collections.emptyMap()`: an explicit empty context.
      self.adapter.set_mdc(Some(&empty_mdc()));
    } else if log.message == "Null MDC" {
      // `null`: no context at all.
      self.adapter.set_mdc(None);
    } else {
      self.adapter.set_mdc(Some(&length_mdc(i32::try_from(log.message.chars().count()).unwrap())));
    }

    self.adapter.log(log.level, log.message.as_str(), &[] as &[&str]);

    self.adapter.clear_mdc();
    Ok(())
  }
}

// "LoggingAdapterTest" must { "mustCallMdcForEveryLog" in { ... } }
#[test]
fn must_call_mdc_for_every_log() {
  let mut spec = debug_spec("LoggingAdapterTest");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<dyn LogEvent>()));
  let adapter = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(0));
  // `system.actorOf(Props.create(ActorWithMDC.class))`: the factory captures a
  // clone of the adapter, and the child started under the probe sends its
  // events into the probe's queue.
  let ref_handle = probe.child_actor_of(Props::new(move || ActorWithMdc::new(adapter.clone())));

  for (level, message) in [
    (LogLevel::Error, "An Error"),
    (LogLevel::Warning, "A Warning"),
    (LogLevel::Info, "Some Info"),
    (LogLevel::Debug, "No MDC for 4th call"),
    (LogLevel::Debug, "And now yes, a debug with MDC"),
  ] {
    probe.send(&ref_handle, Log::new(level, message));
    spec.system_mut().run_until_idle();
  }

  // The original reads each event with `expectLog(level, message[, mdc])` from
  // the same test actor, in order, and checks the level the event carries. The
  // port reads each event from the same probe with the concrete type of the
  // level that call used, so the order and the level are both checked.
  let an_error: Error = probe.expect_msg_type();
  assert_eq!(an_error.message(), Some("An Error"));
  assert_eq!(an_error.level(), LogLevel::Error);
  assert_eq!(an_error.mdc(), &length_mdc(8));

  let a_warning: Warning = probe.expect_msg_type();
  assert_eq!(a_warning.message(), Some("A Warning"));
  assert_eq!(a_warning.level(), LogLevel::Warning);
  assert_eq!(a_warning.mdc(), &length_mdc(9));

  let some_info: Info = probe.expect_msg_type();
  assert_eq!(some_info.message(), Some("Some Info"));
  assert_eq!(some_info.level(), LogLevel::Info);
  assert_eq!(some_info.mdc(), &length_mdc(9));

  let no_mdc: Debug = probe.expect_msg_type();
  assert_eq!(no_mdc.message(), Some("No MDC for 4th call"));
  assert_eq!(no_mdc.level(), LogLevel::Debug);
  assert_eq!(no_mdc.mdc(), &empty_mdc());

  let with_mdc: Debug = probe.expect_msg_type();
  assert_eq!(with_mdc.message(), Some("And now yes, a debug with MDC"));
  assert_eq!(with_mdc.level(), LogLevel::Debug);
  assert_eq!(with_mdc.mdc(), &length_mdc(29));

  spec.terminate();
}

// "LoggingAdapterTest" must { "mustSupportMdcNull" in { ... } }
#[test]
fn must_support_mdc_null() {
  let mut spec = debug_spec("LoggingAdapterTest");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<dyn LogEvent>()));
  let adapter = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(0));
  let ref_handle = probe.child_actor_of(Props::new(move || ActorWithMdc::new(adapter.clone())));

  probe.send(&ref_handle, Log::new(LogLevel::Info, "Null MDC"));
  spec.system_mut().run_until_idle();

  let info: Info = probe.expect_msg_type();
  assert_eq!(info.message(), Some("Null MDC"));
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(info.mdc(), &empty_mdc());

  spec.terminate();
}

// "LoggingAdapterTest" must { "mustBeAbleToCreateLogEventsWithOldConstructor" in { ... } }
#[test]
fn must_be_able_to_create_log_events_with_old_constructor() {
  // `new Error(new Exception(), "logSource", LoggingAdapterTest.class, "The message")`
  // `new Exception()` has no message; the port's cause type prints its class
  // name through `Debug`, which is what `Error::with_cause` keeps as the name.
  let caused = Error::with_cause(PlainException, SPEC_CLASS.to_string(), 0, "The message");
  assert_eq!(caused.message(), Some("The message"));
  assert_eq!(caused.cause_name(), Some(PlainException::NAME));

  // `new Error("logSource", LoggingAdapterTest.class, "The message")`
  let error = Error::new(SPEC_CLASS.to_string(), 0, "The message");
  assert_eq!(error.message(), Some("The message"));
  assert_eq!(error.level(), LogLevel::Error);
  assert_eq!(error.mdc(), &empty_mdc());

  // `new Warning("logSource", LoggingAdapterTest.class, "The message")`
  let warning = Warning::new(SPEC_CLASS.to_string(), 0, "The message");
  assert_eq!(warning.message(), Some("The message"));
  assert_eq!(warning.level(), LogLevel::Warning);
  assert_eq!(warning.mdc(), &empty_mdc());

  // `new Info("logSource", LoggingAdapterTest.class, "The message")`
  let info = Info::new(SPEC_CLASS.to_string(), 0, "The message");
  assert_eq!(info.message(), Some("The message"));
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(info.mdc(), &empty_mdc());

  // `new Debug("logSource", LoggingAdapterTest.class, "The message")`
  let debug = Debug::new(SPEC_CLASS.to_string(), 0, "The message");
  assert_eq!(debug.message(), Some("The message"));
  assert_eq!(debug.level(), LogLevel::Debug);
  assert_eq!(debug.mdc(), &empty_mdc());
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Other(u32);

fn publish_log_events(stream: &EventStream, [error, warning, info, debug]: [&str; 4]) {
  stream.publish(Error::new(SPEC_CLASS.to_string(), 0, error));
  stream.publish(Warning::new(SPEC_CLASS.to_string(), 0, warning));
  stream.publish(Info::new(SPEC_CLASS.to_string(), 0, info));
  stream.publish(Debug::new(SPEC_CLASS.to_string(), 0, debug));
}

fn expect_log_events(probe: &mut TestProbe, [error, warning, info, debug]: [&str; 4]) {
  assert_eq!(probe.expect_msg_type::<Error>().message(), Some(error));
  expect_non_error_events(probe, [warning, info, debug]);
}

fn expect_non_error_events(probe: &mut TestProbe, [warning, info, debug]: [&str; 3]) {
  assert_eq!(probe.expect_msg_type::<Warning>().message(), Some(warning));
  assert_eq!(probe.expect_msg_type::<Info>().message(), Some(info));
  assert_eq!(probe.expect_msg_type::<Debug>().message(), Some(debug));
}

#[test]
fn log_event_subscription_routes_only_matching_concrete_events() {
  let mut spec = FraktorSpec::new("LogEventSubscription");
  let stream = EventStream::new(spec.system().downgrade(), false);
  let cloned_stream = stream.clone();
  let mut parent = TestProbe::new(spec.system_mut());
  let mut direct_error = TestProbe::new(spec.system_mut());
  let mut overlapping = TestProbe::new(spec.system_mut());
  let mut any = TestProbe::new(spec.system_mut());
  let log_event = EventClass::of::<dyn LogEvent>();
  let error = EventClass::of::<Error>();

  assert!(cloned_stream.subscribe(Some(parent.ref_handle()), log_event));
  assert!(stream.subscribe(Some(direct_error.ref_handle()), error));
  assert!(cloned_stream.subscribe(Some(overlapping.ref_handle()), log_event));
  assert!(!stream.subscribe(Some(overlapping.ref_handle()), log_event));
  let added_overlapping_error = stream.subscribe(Some(overlapping.ref_handle()), error);
  assert!(stream.subscribe(Some(any.ref_handle()), EventClass::any()));
  spec.system_mut().run_until_idle();

  let initial = ["initial error", "initial warning", "initial info", "initial debug"];
  publish_log_events(&stream, initial);
  stream.publish(Other(7));
  spec.system_mut().run_until_idle();
  expect_log_events(&mut any, initial);
  assert_eq!(any.expect_msg_type::<Other>(), Other(7));
  assert_eq!(direct_error.expect_msg_type::<Error>().message(), Some(initial[0]));
  expect_log_events(&mut parent, initial);
  expect_log_events(&mut overlapping, initial);
  assert!(!added_overlapping_error);
  for probe in [&mut parent, &mut direct_error, &mut overlapping, &mut any] {
    probe.expect_no_message(Duration::ZERO);
  }

  assert!(stream.unsubscribe(Some(parent.ref_handle()), error));
  let after_child_removal =
    ["child removed error", "child removed warning", "child removed info", "child removed debug"];
  publish_log_events(&cloned_stream, after_child_removal);
  spec.system_mut().run_until_idle();
  let [child_error, warning, info, debug] = after_child_removal;
  expect_non_error_events(&mut parent, [warning, info, debug]);
  assert_eq!(direct_error.expect_msg_type::<Error>().message(), Some(child_error));
  expect_log_events(&mut overlapping, after_child_removal);
  expect_log_events(&mut any, after_child_removal);
  for probe in [&mut parent, &mut direct_error, &mut overlapping, &mut any] {
    probe.expect_no_message(Duration::ZERO);
  }

  assert!(cloned_stream.subscribe(Some(parent.ref_handle()), log_event));
  stream.publish(Error::new(SPEC_CLASS.to_string(), 0, "restored error"));
  spec.system_mut().run_until_idle();
  for probe in [&mut parent, &mut direct_error, &mut overlapping, &mut any] {
    assert_eq!(probe.expect_msg_type::<Error>().message(), Some("restored error"));
    probe.expect_no_message(Duration::ZERO);
  }

  assert!(stream.unsubscribe(Some(parent.ref_handle()), log_event));
  assert!(!cloned_stream.unsubscribe(Some(parent.ref_handle()), log_event));
  assert!(cloned_stream.unsubscribe(Some(overlapping.ref_handle()), log_event));
  stream.unsubscribe_all(Some(any.ref_handle()));
  let after_parent_removal =
    ["parent removed error", "parent removed warning", "parent removed info", "parent removed debug"];
  publish_log_events(&stream, after_parent_removal);
  stream.publish(Other(8));
  spec.system_mut().run_until_idle();
  assert_eq!(direct_error.expect_msg_type::<Error>().message(), Some(after_parent_removal[0]));
  for probe in [&mut parent, &mut direct_error, &mut overlapping, &mut any] {
    probe.expect_no_message(Duration::ZERO);
  }
  spec.terminate();
}
