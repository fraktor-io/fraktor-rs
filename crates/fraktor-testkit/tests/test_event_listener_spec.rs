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

// Checked against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f): the upstream test
// file is the same as in v1.7.1.
// The record is docs/baseline/pekko-v2.0.0-migration/batch-3.md.
//
// Ported from Pekko v1.7.1:
//   testkit/src/test/scala/org/apache/pekko/testkit/TestEventListenerSpec.scala
//
// Original test names are kept as comments next to each ported case.

use core::any::Any;
use core::fmt;

use fraktor_actor_kernel::kernel::actor::logging;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::implicit_sender::ImplicitSender;

const SPEC_SYSTEM_NAME: &str = "TestEventListenerSpec";

// The original defines `AnError` as a private class inside the spec. The port
// carries it as a value that records its name, because a Rust filter selects an
// error by that name instead of by a runtime class.
struct AnError;

impl AnError {
  const NAME: &'static str = "AnError";

  fn new() -> Self {
    Self
  }
}

impl fmt::Debug for AnError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", Self::NAME)
  }
}

impl fmt::Display for AnError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", Self::NAME)
  }
}

// The original defines `AnotherError` as a local object that extends
// `Exception`, unrelated to `AnError`.
struct AnotherError;

impl AnotherError {
  const NAME: &'static str = "AnotherError";
}

impl fmt::Debug for AnotherError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", Self::NAME)
  }
}

impl fmt::Display for AnotherError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", Self::NAME)
  }
}

struct TestEventListenerSpecCase {
  fraktor_spec: FraktorSpec,
}

impl TestEventListenerSpecCase {
  fn new() -> Self {
    Self { fraktor_spec: FraktorSpec::new(SPEC_SYSTEM_NAME) }
  }

  // `private def errorNoCause = Error(self.path.toString, this.getClass, "this is an error")`
  fn error_no_cause(&self) -> logging::Error {
    logging::Error::new(self.log_source(), 3, "this is an error")
  }

  // `private def errorWithCause(cause) = Error(cause, self.path.toString, this.getClass, "this is an error")`
  fn error_with_cause<C>(&self, cause: C) -> logging::Error
  where
    C: Any + fmt::Debug + 'static,
  {
    logging::Error::with_cause(cause, self.log_source(), 3, "this is an error")
  }

  // `private def warningNoCause = Warning(self.path.toString, this.getClass, "this is a warning")`
  fn warning_no_cause(&self) -> logging::Warning {
    logging::Warning::new(self.log_source(), 3, "this is a warning")
  }

  // `private def warningWithCause(cause) = Warning(cause, self.path.toString, this.getClass, "this is a warning", Logging.emptyMDC)`
  fn warning_with_cause<C>(&self, cause: C) -> logging::Warning
  where
    C: Any + fmt::Debug + 'static,
  {
    logging::Warning::with_cause(cause, self.log_source(), 3, "this is a warning", logging::empty_mdc())
  }

  // `self.path.toString`, where `self` is the implicit sender (the test actor).
  // The port also names the log class of the original, `this.getClass`, as 3.
  fn log_source(&self) -> String {
    ImplicitSender::self_actor_ref(&self.fraktor_spec).path().to_string()
  }
}

impl Drop for TestEventListenerSpecCase {
  fn drop(&mut self) {
    self.fraktor_spec.terminate();
  }
}

// "The classic EventFilter.error" must { "filter errors without cause" in { ... } }
#[test]
fn classic_error_filter_errors_without_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::error();

  assert!(filter.apply(&spec.error_no_cause()));
}

// "The classic EventFilter.error" must { "filter errors with cause" in { ... } }
#[test]
fn classic_error_filter_errors_with_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::error();

  assert!(filter.apply(&spec.error_with_cause(AnError::new())));
}

// "The typed EventFilter" must { "not filter errors without cause" in { ... } }
#[test]
fn typed_filter_does_not_filter_errors_without_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::typed(AnError::NAME);

  assert!(!filter.apply(&spec.error_no_cause()));
}

// "The typed EventFilter" must { "not filter errors with an unrelated cause" in { ... } }
#[test]
fn typed_filter_does_not_filter_errors_with_unrelated_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::typed(AnError::NAME);

  assert!(!filter.apply(&spec.error_with_cause(AnotherError)));
}

// "The typed EventFilter" must { "filter errors with a matching cause" in { ... } }
#[test]
fn typed_filter_filters_errors_with_matching_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::typed(AnError::NAME);

  assert!(filter.apply(&spec.error_with_cause(AnError::new())));
}

// "The EventFilter[NoCause]" must { "filter errors without cause" in { ... } }
#[test]
fn no_cause_filter_filters_errors_without_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::typed(logging::Error::NO_CAUSE_NAME);

  assert!(filter.apply(&spec.error_no_cause()));
}

// "The EventFilter[NoCause]" must { "filter errors with (any) cause" in { ... } }
//
// The original keeps the current behaviour: the `NoCause` filter also matches
// events that do carry a cause. See the comment at TestEventListenerSpec.scala:59.
#[test]
fn no_cause_filter_filters_errors_with_any_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::typed(logging::Error::NO_CAUSE_NAME);

  assert!(filter.apply(&spec.error_with_cause(AnError::new())));
}

// "The classic EventFilter.warning" must { "filter warnings without cause" in { ... } }
#[test]
fn classic_warning_filter_warnings_without_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::warning();

  assert!(filter.apply(&spec.warning_no_cause()));
}

// "The classic EventFilter.warning" must { "filter warning with cause" in { ... } }
#[test]
fn classic_warning_filter_warning_with_cause() {
  let spec = TestEventListenerSpecCase::new();

  let filter = EventFilter::warning();

  assert!(filter.apply(&spec.warning_with_cause(AnError::new())));
}
