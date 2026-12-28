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

//! Ported from Pekko's `LoggingTestKitSpec` (v2.0.0,
//! `actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/
//! LoggingEventFilterSpec.scala`).

use std::{
  collections::BTreeMap,
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_testkit_typed::logging_test_kit::{LoggingEvent, LoggingTestKit};

/// `AnError`.
use std::any;
use std::thread;
struct AnError;

/// `AnotherError`.
struct AnotherError;

fn logger_name() -> &'static str {
  any::type_name::<LoggingEvent>()
}

/// An event logged now on this thread, as the original builds each one with
/// `Thread.currentThread().getName` and `System.currentTimeMillis()`.
fn event(level: LogLevel, message: &str) -> LoggingEvent {
  let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("the clock is after the epoch").as_millis();
  LoggingEvent::new(level, logger_name(), message)
    .with_thread_name(thread::current().name().unwrap_or_default())
    .with_time_stamp(i64::try_from(now).expect("the time fits"))
}

fn error_no_cause() -> LoggingEvent {
  event(LogLevel::Error, "this is an error")
}

fn error_with_cause<C: 'static>() -> LoggingEvent {
  event(LogLevel::Error, "this is an error").with_cause::<C>()
}

fn warning_no_cause() -> LoggingEvent {
  event(LogLevel::Warn, "this is a warning")
}

fn warning_with_cause<C: 'static>() -> LoggingEvent {
  event(LogLevel::Warn, "this is a warning").with_cause::<C>()
}

fn warning_with_source(source: &str) -> LoggingEvent {
  event(LogLevel::Warn, "this is a warning").with_mdc(mdc(&[("pekkoSource", source)]))
}

fn mdc(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
  entries.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
}

#[test]
fn the_logging_event_filter_error_must_filter_errors_without_cause() {
  let filter = LoggingTestKit::empty().with_log_level(LogLevel::Error);
  assert!(filter.matches(&error_no_cause()));
}

#[test]
fn the_logging_event_filter_error_must_filter_errors_with_cause() {
  let filter = LoggingTestKit::empty().with_log_level(LogLevel::Error);
  assert!(filter.matches(&error_with_cause::<AnError>()));
}

#[test]
fn the_logging_event_filter_error_must_filter_error_with_matching_message() {
  assert!(LoggingTestKit::error("an error").matches(&error_with_cause::<AnError>()));
  assert!(LoggingTestKit::error("an error").matches(&error_no_cause()));
  assert!(!LoggingTestKit::error("another error").matches(&error_no_cause()));
}

#[test]
fn the_logging_event_filter_error_must_filter_with_matching_mdc() {
  assert!(LoggingTestKit::empty().with_mdc(mdc(&[("a", "A")])).matches(&error_no_cause().with_mdc(mdc(&[("a", "A")]))));
  assert!(LoggingTestKit::empty()
    .with_mdc(mdc(&[("a", "A"), ("b", "B")]))
    .matches(&error_no_cause().with_mdc(mdc(&[("a", "A"), ("b", "B")]))));
  assert!(LoggingTestKit::empty()
    .with_mdc(mdc(&[("a", "A")]))
    .matches(&error_no_cause().with_mdc(mdc(&[("a", "A"), ("b", "B")]))));
  assert!(!LoggingTestKit::empty()
    .with_mdc(mdc(&[("a", "A"), ("b", "B")]))
    .matches(&error_no_cause().with_mdc(mdc(&[("a", "A")]))));
  assert!(!LoggingTestKit::empty().with_mdc(mdc(&[("a", "A"), ("b", "B")])).matches(&error_no_cause()));
}

#[test]
fn the_logging_event_filter_with_cause_must_not_filter_errors_without_cause() {
  let filter = LoggingTestKit::error_cause::<AnError>();
  assert!(!filter.matches(&error_no_cause()));
}

#[test]
fn the_logging_event_filter_with_cause_must_not_filter_errors_with_an_unrelated_cause() {
  let filter = LoggingTestKit::error_cause::<AnError>();
  assert!(!filter.matches(&error_with_cause::<AnotherError>()));
}

#[test]
fn the_logging_event_filter_with_cause_must_filter_errors_with_a_matching_cause() {
  let filter = LoggingTestKit::error_cause::<AnError>();
  assert!(filter.matches(&error_with_cause::<AnError>()));
}

#[test]
fn the_logging_event_filter_with_cause_must_filter_errors_with_a_matching_cause_and_message() {
  let filter = LoggingTestKit::error("this is an error").with_cause::<AnError>();
  assert!(filter.matches(&error_with_cause::<AnError>()));
}

#[test]
fn the_logging_event_filter_warn_must_filter_warnings_without_cause() {
  let filter = LoggingTestKit::empty().with_log_level(LogLevel::Warn);
  assert!(filter.matches(&warning_no_cause()));
}

#[test]
fn the_logging_event_filter_warn_must_filter_warning_with_cause() {
  let filter = LoggingTestKit::empty().with_log_level(LogLevel::Warn);
  assert!(filter.matches(&warning_with_cause::<AnError>()));
}

#[test]
fn the_logging_event_filter_warn_must_filter_warning_with_matching_message() {
  assert!(LoggingTestKit::warn("this is a warning").matches(&warning_with_cause::<AnError>()));
  assert!(!LoggingTestKit::warn("this is another warning").matches(&warning_with_cause::<AnError>()));
}

#[test]
fn the_logging_event_filter_warn_must_filter_warning_with_matching_source() {
  let source = "pekko://Sys/user/foo";
  assert!(LoggingTestKit::empty()
    .with_log_level(LogLevel::Warn)
    .with_source(source)
    .matches(&warning_with_source(source)));
  assert!(!LoggingTestKit::empty()
    .with_log_level(LogLevel::Warn)
    .with_source("pekko://Sys/user/bar")
    .matches(&warning_with_source(source)));
}
