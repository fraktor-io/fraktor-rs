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

use fraktor_actor_domain::event::LoggedCause;
use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, Mdc};
use fraktor_actor_kernel::kernel::actor::Props;

use super::*;
use crate::fraktorspec::FraktorSpec;

#[test]
fn testkit_dead_letter_warning_uses_recipient_log_class() {
  let mut spec = FraktorSpec::new("DeadLetterWarningClass");
  let sender = spec.system().dead_letters();
  let actor = spec.system_mut().actor_of(Props::empty());
  let missing = spec.system().resolve_actor_ref(&actor.path().with_child("missing"));
  let registry = EventSinkRegistry::new();

  for (recipient, log_class) in [(sender.clone(), -1), (actor, -2), (missing, 0)] {
    let letter = DeadLetter::new("boom", sender.clone(), recipient.clone());
    let warning =
      registry.unfiltered_dead_letter_warning(&letter, DeadLetterKind::WithoutSender, EventFilterSource::Sink).unwrap();
    assert_eq!(warning.log_source(), recipient.path().to_string());
    assert_eq!(warning.log_class(), log_class);
  }
}

#[test]
fn testkit_event_output_keeps_level_marker_mdc_message_and_error_cause() {
  let error = FormattedEvent {
    level: LogLevel::Error,
    marker: Some("AUDIT"),
    mdc: Mdc::from([("requestId".into(), 7_i32.into()), ("user".into(), "alice".into())]),
    message: Some("request failed"),
    cause: LoggedCause::Real,
    cause_name: Some("DiagnosticCause"),
    cause_message: Some("permission denied"),
  };
  let mut output = String::new();
  EventSinkRegistry::format_event(&error, &mut output).unwrap();
  assert_eq!(
    output,
    "[ERROR] [AUDIT] [sample][requestId:7][user:alice] request failed\nDiagnosticCause: permission denied"
  );

  let warning = FormattedEvent {
    level: LogLevel::Warning,
    marker: None,
    mdc: empty_mdc(),
    message: None,
    cause: LoggedCause::Real,
    cause_name: Some("IgnoredCause"),
    cause_message: Some("ignored"),
  };
  let mut output = String::new();
  EventSinkRegistry::format_event(&warning, &mut output).unwrap();
  assert_eq!(output, "[WARN] [sample] null");
}

/// `TestEventListener` prints through `StdOutLogger`, whose `stackTraceFor`
/// writes nothing for `Error.NoCause` (Logging.scala:868-871, 1165-1174).
#[test]
fn testkit_event_output_leaves_out_the_null_cause_of_an_error() {
  let error = FormattedEvent {
    level: LogLevel::Error,
    marker: None,
    mdc: empty_mdc(),
    message: Some("request failed"),
    cause: LoggedCause::NoCause,
    cause_name: Some("NoCause"),
    cause_message: None,
  };
  let mut output = String::new();
  EventSinkRegistry::format_event(&error, &mut output).unwrap();
  assert_eq!(output, "[ERROR] [sample] request failed");
}

/// An application's own cause whose `Debug` text is that of `Error.NoCause`.
#[derive(core::fmt::Debug)]
struct NoCause;

/// `stackTraceFor` compares with the object `Error.NoCause` itself
/// (Logging.scala:868-871, 1165-1174), so a cause that only has its name is
/// written (#3939).
#[test]
fn testkit_event_output_keeps_a_real_cause_called_no_cause() {
  for error in [
    Error::with_cause(NoCause, String::from("sample"), 0, "request failed"),
    Error::with_cause_name("NoCause", String::from("sample"), 0, "request failed"),
  ] {
    let mut output = String::new();
    EventSinkRegistry::format_event(&error, &mut output).unwrap();
    assert_eq!(output, "[ERROR] [sample] request failed\nNoCause");
  }
}

struct FormattedEvent {
  level: LogLevel,
  marker: Option<&'static str>,
  mdc: Mdc,
  message: Option<&'static str>,
  cause: LoggedCause,
  cause_name: Option<&'static str>,
  cause_message: Option<&'static str>,
}

impl LogEvent for FormattedEvent {
  fn level(&self) -> LogLevel {
    self.level
  }

  fn log_source(&self) -> &str {
    "sample"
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

  fn marker_name(&self) -> Option<&str> {
    self.marker
  }

  fn logged_cause(&self) -> LoggedCause {
    self.cause
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name
  }

  fn cause_message(&self) -> Option<&str> {
    self.cause_message
  }
}
