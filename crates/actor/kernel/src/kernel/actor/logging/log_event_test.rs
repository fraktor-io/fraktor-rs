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

use alloc::string::String;

use fraktor_actor_domain::event::LoggedCause;

use crate::kernel::actor::logging::{empty_mdc, Error, LogEvent, LogLevel, Mdc, Warning};
use crate::kernel::actor::supervision::{FailureCause, FailureKind};

/// The name of `Error.NoCause`, here as the name of an application's cause.
const NO_CAUSE: &str = "NoCause";

struct NamedCause {
  level: LogLevel,
  cause_name: Option<&'static str>,
  mdc: Mdc,
}

impl LogEvent for NamedCause {
  fn level(&self) -> LogLevel {
    self.level
  }

  fn log_source(&self) -> &str {
    "source"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    None
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name
  }
}

/// An event that stands for `Error.NoCause` itself.
struct NullObjectCause(NamedCause);

impl LogEvent for NullObjectCause {
  fn level(&self) -> LogLevel {
    self.0.level()
  }

  fn log_source(&self) -> &str {
    self.0.log_source()
  }

  fn log_class(&self) -> i32 {
    self.0.log_class()
  }

  fn message(&self) -> Option<&str> {
    self.0.message()
  }

  fn mdc(&self) -> &Mdc {
    self.0.mdc()
  }

  fn logged_cause(&self) -> LoggedCause {
    LoggedCause::NoCause
  }

  fn cause_name(&self) -> Option<&str> {
    self.0.cause_name()
  }
}

#[derive(Debug)]
struct NoCause;

fn source() -> String {
  String::from("source")
}

/// A failure whose thrower gave neither a type name nor a message.
fn nameless_failure() -> FailureCause {
  FailureCause::thrown(FailureKind::MessageHandling, None, None)
}

#[test]
fn the_level_and_the_cause_tell_whether_an_event_has_a_throwable() {
  for (level, no_cause, real) in [
    (LogLevel::Off, false, false),
    (LogLevel::Error, false, true),
    (LogLevel::Warning, true, true),
    (LogLevel::Info, false, false),
    (LogLevel::Debug, false, false),
  ] {
    let named = |cause_name| NamedCause { level, cause_name, mdc: empty_mdc() };
    assert!(!named(None).has_throwable(), "{level:?}");
    for cause_name in [NO_CAUSE, "IllegalStateException", ""] {
      assert_eq!(named(Some(cause_name)).has_throwable(), real, "{level:?}, {cause_name:?}");
    }
    for cause_name in [None, Some(NO_CAUSE), Some("IllegalStateException")] {
      assert_eq!(NullObjectCause(named(cause_name)).has_throwable(), no_cause, "{level:?}, {cause_name:?}");
    }
  }
}

#[test]
fn an_error_with_a_cause_has_a_throwable_whatever_the_cause_is_called() {
  let nameless = Error::with_failure_cause(&nameless_failure(), source(), 0, "failed");
  assert_eq!(nameless.cause_name(), Some("Throwable"));
  for error in [
    Error::with_cause(NoCause, source(), 0, "failed"),
    Error::with_cause_name(NO_CAUSE, source(), 0, "failed"),
    Error::with_cause_and_message(String::from(NO_CAUSE), None, source(), 0, None),
    nameless,
  ] {
    assert!(error.has_throwable(), "{:?}", error.cause_name());
    assert!(error.without_message().has_throwable());
  }
  assert!(!Error::new(source(), 0, "failed").has_throwable());
  assert!(!Error::without_cause(source(), 0, None).has_throwable());
}

#[test]
fn a_warning_with_a_cause_has_a_throwable_whatever_the_cause_is_called() {
  for warning in [
    Warning::with_cause(NoCause, source(), 0, "failed", empty_mdc()),
    Warning::with_failure_cause(&nameless_failure(), source(), 0, "failed"),
  ] {
    assert!(warning.has_throwable(), "{:?}", warning.cause_name());
  }
  assert!(!Warning::new(source(), 0, "failed").has_throwable());
}
