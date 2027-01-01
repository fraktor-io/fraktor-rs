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

use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, Error, Info, LogEvent, LogLevel, Mdc, Warning};
use fraktor_testkit::event_filter::EventFilter;

const SOURCE: &str = "pekko://EventFilterNullMessage/user/subject";
const OTHER_SOURCE: &str = "pekko://EventFilterNullMessage/user/other";

/// An error event whose message, cause and cause message a case sets freely.
struct Failure {
  source: &'static str,
  message: Option<&'static str>,
  cause_name: Option<&'static str>,
  cause_message: Option<&'static str>,
  is_no_stack_trace: bool,
  mdc: Mdc,
}

impl Failure {
  fn new(message: Option<&'static str>, cause_name: Option<&'static str>, cause_message: Option<&'static str>) -> Self {
    Self { source: SOURCE, message, cause_name, cause_message, is_no_stack_trace: false, mdc: empty_mdc() }
  }

  fn from(mut self, source: &'static str) -> Self {
    self.source = source;
    self
  }

  fn marked_as_no_stack_trace(mut self) -> Self {
    self.is_no_stack_trace = true;
    self
  }
}

impl LogEvent for Failure {
  fn level(&self) -> LogLevel {
    LogLevel::Error
  }

  fn log_source(&self) -> &str {
    self.source
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    self.message
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name
  }

  fn cause_message(&self) -> Option<&str> {
    self.cause_message
  }

  fn cause_is_no_stack_trace(&self) -> bool {
    self.is_no_stack_trace
  }
}

// TestEventListener.scala:332-337: an error whose message and cause message are
// both null and whose cause has an empty stack trace matches whatever the
// filter's source and text.

#[test]
fn a_no_stack_trace_error_without_either_message_matches_any_source_and_text() {
  let filter = EventFilter::error().with_source(OTHER_SOURCE).with_message("something else");

  assert!(filter.apply(&Failure::new(None, None, None)), "Error.NoCause is a NoStackTrace");
  assert!(filter.apply(&Failure::new(None, Some("ActorKilledException"), None)));
  assert!(EventFilter::typed("ActorKilledException").pattern("^never$").apply(&Failure::new(
    None,
    Some("ActorKilledException"),
    None
  )));
}

// An exception of an application that mixes in `NoStackTrace` has an empty stack trace as well.
#[test]
fn an_application_no_stack_trace_without_either_message_matches_any_source_and_text() {
  let filter = EventFilter::error().with_source(OTHER_SOURCE).with_message("something else");

  let plain = Failure::new(None, Some("app::MyCause"), None);
  assert!(!filter.apply(&plain));
  assert!(filter.apply(&plain.marked_as_no_stack_trace()));
}

#[test]
fn the_no_stack_trace_rule_still_checks_the_cause_type_first() {
  let event = Failure::new(None, Some("ActorKilledException"), None);

  assert!(!EventFilter::typed("IllegalStateException").apply(&event));
  assert!(!EventFilter::typed("IllegalStateException").with_message("null").apply(&event));
}

#[test]
fn an_ordinary_cause_without_either_message_does_not_match_any_text() {
  let event = Failure::new(None, Some("IllegalStateException"), None);

  assert!(!EventFilter::error().with_message("boom").apply(&event));
  assert!(!EventFilter::error().with_source(OTHER_SOURCE).with_message("null").apply(&event));
  assert!(EventFilter::error().with_message("null").apply(&event), "both messages are compared as `null`");
}

#[test]
fn an_error_missing_only_one_message_is_compared_through_the_other() {
  let only_cause = Failure::new(None, Some("ActorKilledException"), Some("Kill"));
  assert!(EventFilter::error().with_message("Kill").apply(&only_cause));
  assert!(!EventFilter::error().with_message("other").apply(&only_cause), "the NoStackTrace rule needs both missing");

  let only_event = Failure::new(Some("boom"), None, None);
  assert!(EventFilter::error().with_message("boom").apply(&only_event));
  assert!(!EventFilter::error().with_message("other").apply(&only_event));
  assert!(EventFilter::error().with_message("null").apply(&only_event), "Error.NoCause.getMessage is null");
}

#[test]
fn an_empty_message_is_not_a_missing_one() {
  let empty = Failure::new(Some(""), None, Some(""));

  assert!(!EventFilter::error().with_source(OTHER_SOURCE).apply(&empty));
  assert!(!EventFilter::error().with_message("null").apply(&empty));
  assert!(EventFilter::error().with_message("").apply(&empty));
}

#[test]
fn a_missing_message_reads_as_the_text_null() {
  let missing = Warning::new(SOURCE.to_string(), 0, "x").without_message();
  let written = Warning::new(SOURCE.to_string(), 0, "null");

  for filter in [
    EventFilter::warning().with_message("null"),
    EventFilter::warning().start("nu"),
    EventFilter::warning().pattern("^null$"),
  ] {
    assert!(filter.apply(&missing), "{filter:?} matches a missing message");
    assert!(filter.apply(&written), "{filter:?} matches the text null");
  }
  assert!(!EventFilter::warning().with_message("").apply(&missing));
  assert!(!EventFilter::warning().pattern("^$").apply(&missing));
  assert!(EventFilter::info().with_message("null").apply(&Info::new(SOURCE.to_string(), 0, "x").without_message()));
}

#[test]
fn the_source_is_checked_outside_the_no_stack_trace_rule() {
  let event = Failure::new(None, Some("IllegalStateException"), Some("boom")).from(OTHER_SOURCE);

  assert!(!EventFilter::error().with_source(SOURCE).with_message("boom").apply(&event));
  assert!(EventFilter::error().with_source(OTHER_SOURCE).with_message("boom").apply(&event));
}

#[test]
fn a_kernel_error_without_a_message_is_matched_like_pekko() {
  let error = Error::with_cause_name("IllegalStateException", SOURCE.to_string(), 0, "x").without_message();

  assert!(!EventFilter::error().with_message("x").apply(&error));
  assert!(EventFilter::error().with_message("null").apply(&error));
}

// TestEventListener.scala:334-335: `Error.NoCause` is an object without a stack
// trace, and a cause that only has its name is an ordinary one (#3939).

#[test]
fn a_real_cause_called_no_cause_without_either_message_does_not_match_any_text() {
  let event = Error::with_cause_name("NoCause", SOURCE.to_string(), 0, "x").without_message();

  assert!(!EventFilter::error().with_message("boom").apply(&event));
  assert!(!EventFilter::error().with_source(OTHER_SOURCE).with_message("null").apply(&event));
  assert!(EventFilter::error().with_message("null").apply(&event), "both messages are compared as `null`");

  let no_cause = Error::new(SOURCE.to_string(), 0, "x").without_message();
  assert!(EventFilter::error().with_source(OTHER_SOURCE).with_message("boom").apply(&no_cause));
}
