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

// The four ported cases in `logging_adapter_test.rs` drive the adapter with an
// argument count that matches the `{}` placeholders in every template. The
// formatting entry the earlier milestone reads (`formatImpl` in Pekko's
// `Logging.scala`) has two branches those cases never reach:
//   * fewer arguments than placeholders leaves the unmatched `{}` in place
//     rather than panicking;
//   * more arguments than placeholders appends ` WARNING arguments left: <n>`
//     with the count of the arguments that were not consumed.
//
// This file checks both branches through the same public publish entry the
// ported cases use, so the delivered event's message is read exactly as a
// public caller would read it. The branch inputs mirror `formatImpl`:
// every `{}` is filled left to right, the substitution text is never scanned
// again, and the extra-argument warning follows the formatted text.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug, Error, LogClass, LogEvent, LogLevel, LogPublisher, Mdc, MdcValue, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const SPEC_CLASS: &str = "org.apache.pekko.event.LoggingAdapterTest";
const SPEC_LOG_CLASS: i32 = 0;

/// A system whose stream publishes `Debug`, as `pekko.loglevel = DEBUG` makes
/// Pekko's: the publisher asks the stream's level before it publishes.
fn debug_spec(name: &str) -> FraktorSpec {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Debug));
  FraktorSpec::with_setup(name, setup)
}

#[test]
fn missing_argument_keeps_the_unmatched_placeholder() {
  let mut spec = debug_spec("LogPublisherFormat");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(SPEC_LOG_CLASS));

  // Two placeholders, one argument: the first `{}` is filled and the second
  // stays as written, so the caller does not have to supply an argument for
  // every placeholder.
  log.log(LogLevel::Debug, "First {}, second {}", &[&"one"]);
  spec.system_mut().run_until_idle();
  let debug: Debug = probe.expect_msg_type();
  assert_eq!(debug.message(), Some("First one, second {}"));

  spec.terminate();
}

#[test]
fn extra_arguments_append_a_warning_with_the_leftover_count() {
  let mut spec = debug_spec("LogPublisherFormat");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(SPEC_LOG_CLASS));

  // One placeholder, three arguments: the first fills the placeholder, the
  // other two are counted and reported after the text.
  log.log(LogLevel::Debug, "Only {}", &[&1, &2, &3]);
  spec.system_mut().run_until_idle();
  let debug: Debug = probe.expect_msg_type();
  assert_eq!(debug.message(), Some("Only 1 WARNING arguments left: 2"));

  spec.terminate();
}

#[test]
fn empty_arguments_keep_the_placeholders_as_written() {
  let mut spec = debug_spec("LogPublisherFormat");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(SPEC_LOG_CLASS));

  // No arguments: every placeholder stays as written.
  log.log(LogLevel::Debug, "Value {}", &[] as &[&str]);
  spec.system_mut().run_until_idle();
  let debug: Debug = probe.expect_msg_type();
  assert_eq!(debug.message(), Some("Value {}"));

  spec.terminate();
}

#[test]
fn clearing_diagnostic_context_removes_it_from_later_events() {
  let mut spec = debug_spec("LogPublisherMdc");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let mut log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(SPEC_LOG_CLASS));
  let mdc = Mdc::from([("messageLength".to_owned(), MdcValue::from(3_i32))]);

  log.set_mdc(Some(&mdc));
  log.log(LogLevel::Debug, "abc", &[] as &[&str]);
  log.clear_mdc();
  log.log(LogLevel::Debug, "def", &[] as &[&str]);
  spec.system_mut().run_until_idle();

  let before_clear: Debug = probe.expect_msg_type();
  assert_eq!(before_clear.message(), Some("abc"));
  assert_eq!(before_clear.mdc(), &mdc);
  let after_clear: Debug = probe.expect_msg_type();
  assert_eq!(after_clear.message(), Some("def"));
  assert!(after_clear.mdc().is_empty());
  spec.terminate();
}

#[test]
fn independent_stream_without_unsubscriber_stops_delivering_after_drop() {
  let mut spec = FraktorSpec::new("LogPublisherOwnership");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = EventStream::new(spec.system().downgrade(), false);
  // A stream made directly passes no level until one is set (#1616).
  stream.set_log_level(LogLevel::Debug);
  for class in [EventClass::of::<Debug>(), EventClass::of::<Error>()] {
    assert!(stream.subscribe(Some(probe.ref_handle()), class));
  }
  let log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(SPEC_LOG_CLASS));
  let cause = Arc::new(String::from("owned cause"));

  log.log(LogLevel::Debug, "owned {}", &[7_i32]);
  log.error(cause.clone(), "owned {}", &[7_i32]);
  spec.system_mut().run_until_idle();

  let debug: Debug = probe.expect_msg_type();
  assert_eq!(debug.message(), Some("owned 7"));
  assert_eq!(debug.level(), LogLevel::Debug);
  assert!(debug.mdc().is_empty());
  let error: Error = probe.expect_msg_type();
  assert_eq!(error.message(), Some("owned 7"));
  assert_eq!(error.level(), LogLevel::Error);
  assert!(error.mdc().is_empty());
  let received_cause = error.cause().expect("the error carries the sent cause");
  let received_cause = received_cause.downcast::<String>().expect("the cause keeps its type");
  assert!(Arc::ptr_eq(&cause, &received_cause));
  probe.expect_no_message(Duration::ZERO);

  drop(stream);
  log.log(LogLevel::Debug, "owned {}", &[7_i32]);
  log.error(cause, "owned {}", &[7_i32]);
  spec.system_mut().run_until_idle();
  probe.expect_no_message(Duration::ZERO);

  spec.terminate();
}

#[test]
fn a_warning_carries_the_metadata_of_its_cause() {
  let mut spec = debug_spec("LogPublisherWarningCause");
  let mut probe = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::of::<Warning>()));
  let log = LogPublisher::new(&stream, SPEC_CLASS, LogClass::new(SPEC_LOG_CLASS));

  log.warning_with_cause(fmt::Error, "Failed: {}", &["once"]);
  spec.system_mut().run_until_idle();
  let warning: Warning = probe.expect_msg_type();
  assert_eq!(warning.message(), Some("Failed: once"));
  assert_eq!(warning.cause_name(), Some("Error"));
  assert_eq!(warning.cause_message(), Some(fmt::Error.to_string().as_str()));

  spec.terminate();
}
