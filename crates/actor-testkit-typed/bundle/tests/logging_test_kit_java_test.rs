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

//! Port of Pekko v2.0.0
//! `actor-testkit-typed/src/test/java/org/apache/pekko/actor/testkit/typed/javadsl/LoggingTestKitTest.java`.
//!
//! All three cases are ported here.

use std::{
  any, thread,
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_testkit_typed::{
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  TestError,
};

/// The `RuntimeException` of the original, the superclass of `TestException`:
/// a filter for the subclass does not accept it.
struct RuntimeError;

// LoggingTestKitTest.java L33-43: errorNoCause
fn error_no_cause() -> LoggingEvent {
  let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("the clock is after the epoch").as_millis();
  LoggingEvent::new(LogLevel::Error, any::type_name::<LoggingEvent>(), "this is an error")
    .with_thread_name(thread::current().name().unwrap_or_default())
    .with_time_stamp(i64::try_from(now).expect("the time fits"))
}

// LoggingTestKitTest.java L45-55: errorWithCause
fn error_with_cause<C: 'static>() -> LoggingEvent {
  error_no_cause().with_cause::<C>()
}

// LoggingTestKitTest.java L57-62: filterErrorsWithMatchingMessage
#[test]
fn filter_errors_with_matching_message() {
  assert!(LoggingTestKit::error("an error").matches(&error_with_cause::<TestError>()));
  assert!(LoggingTestKit::error("an error").matches(&error_no_cause()));
  assert!(!LoggingTestKit::error("another error").matches(&error_no_cause()));
}

// LoggingTestKitTest.java L64-80: filterErrorsWithMatchingCause
#[test]
fn filter_errors_with_matching_cause() {
  assert!(LoggingTestKit::error_cause::<TestError>().matches(&error_with_cause::<TestError>()));
  assert!(!LoggingTestKit::error_cause::<TestError>().matches(&error_with_cause::<RuntimeError>()));
  assert!(LoggingTestKit::error("an error").with_cause::<TestError>().matches(&error_with_cause::<TestError>()));
  assert!(!LoggingTestKit::error("another error").with_cause::<TestError>().matches(&error_with_cause::<TestError>()));
}

// LoggingTestKitTest.java L82-87: filterErrorsWithMatchingCustomFunction
#[test]
fn filter_errors_with_matching_custom_function() {
  assert!(LoggingTestKit::custom(|_| true).matches(&error_no_cause()));
  assert!(!LoggingTestKit::custom(|event| event.mdc().contains_key("aKey")).matches(&error_no_cause()));
}
