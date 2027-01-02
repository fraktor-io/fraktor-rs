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

use std::any;

use fraktor_actor_domain::event::LoggedCause;
use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{empty_mdc, Error, LogLevel, Mdc, MdcValue},
    supervision::{ActorError, FailureCause},
    Props,
  },
  routing::AskTimeoutError,
};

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
    assert_eq!(dropped_warning(&Dropped::new("boom", "full", None, recipient)).log_class(), log_class);
  }
}

// `TestEventListener` prints through `StdOutLogger` (TestEventListener.scala
// :557, 569), so the line is that of Logging.scala:1020-1117. The event has no
// time and no thread.
#[test]
fn testkit_event_output_keeps_level_marker_mdc_message_and_error_cause() {
  let error = FormattedEvent {
    level: LogLevel::Error,
    marker: Some("AUDIT"),
    mdc: Mdc::from([
      ("requestId".into(), 7_i32.into()),
      ("role".into(), MdcValue::new("admin")),
      ("user".into(), "alice".into()),
    ]),
    message: Some("request failed"),
    cause: LoggedCause::Real,
    cause_name: Some("DiagnosticCause"),
    cause_message: Some("permission denied"),
  };
  assert_eq!(
    EventSinkRegistry::text_of(&error),
    "[ERROR] [AUDIT][] [] [sample][requestId:7][role:admin][user:alice] request failed (DiagnosticCause: permission \
     denied)\n"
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
  assert_eq!(EventSinkRegistry::text_of(&warning), "[WARN] [] [] [sample] null\n");
}

// `stackTraceFor` writes nothing for `null` and for the object `Error.NoCause`
// (Logging.scala:868-871, 1166). The kind of the cause tells it, not the name.
#[test]
fn testkit_event_output_leaves_out_an_absent_cause() {
  for (cause, cause_name) in [(LoggedCause::Absent, None), (LoggedCause::NoCause, Some("NoCause"))] {
    let error = FormattedEvent {
      level: LogLevel::Error,
      marker: None,
      mdc: empty_mdc(),
      message: Some("request failed"),
      cause,
      cause_name,
      cause_message: None,
    };
    assert_eq!(EventSinkRegistry::text_of(&error), "[ERROR] [] [] [sample] request failed\n");
  }

  let no_cause = EventSinkRegistry::text_of(&Error::new("src".to_owned(), 0, "message"));
  assert!(no_cause.starts_with("[ERROR] ") && no_cause.ends_with(" [src] message\n"), "{no_cause}");
  assert_eq!(no_cause.lines().count(), 1, "{no_cause}");
}

// `stackTraceFor` writes ` (<class>: <message>)` on the line of the event for a
// `NoStackTrace`, also when it has a cause (Logging.scala:1167).
#[test]
fn testkit_event_output_writes_a_no_stack_trace_cause_on_the_line_of_the_event() {
  let error = ActorError::custom(AskTimeoutError::new("timed out")).with_cause(ActorError::custom("root cause"));
  let cause = FailureCause::from_actor_error(error);

  let text = EventSinkRegistry::text_of(&Error::with_failure_cause(&cause, "src".to_owned(), 0, "message"));

  let class = any::type_name::<AskTimeoutError>();
  assert!(text.ends_with(&format!(" [src] message ({class}: timed out)\n")), "{text}");
  assert_eq!(text.lines().count(), 1, "{text}");
}

// `stackTraceFor` writes a line break and `printStackTrace` for any other cause
// (Logging.scala:1168-1173): the class, the frames, and each `getCause`.
#[test]
fn testkit_event_output_writes_the_stack_trace_and_the_nested_causes_below_the_event() {
  let middle = ActorError::custom(String::from("middle cause")).with_cause(ActorError::custom("root cause"));
  let cause = FailureCause::from_actor_error(ActorError::custom("outer cause").with_cause(middle));

  let text = EventSinkRegistry::text_of(&Error::with_failure_cause(&cause, "src".to_owned(), 0, "message"));

  let lines: Vec<&str> = text.lines().collect();
  assert!(lines[0].ends_with(" [src] message"), "{text}");
  assert_eq!(lines[1], "&str: outer cause", "{text}");
  let (frames, causes) = lines[2..].split_at(lines.len().saturating_sub(4));
  assert!(frames.iter().any(|line| line.contains("with_failure_cause")), "{text}");
  assert_eq!(causes, ["Caused by: alloc::string::String: middle cause", "Caused by: &str: root cause"], "{text}");
}

/// An application's own cause whose `Debug` text is that of `Error.NoCause`.
#[derive(core::fmt::Debug)]
struct NoCause;

/// `stackTraceFor` compares with the object `Error.NoCause` itself
/// (Logging.scala:868-871, 1165-1174), so a cause that only has its name is
/// written with its stack trace (#3939).
#[test]
fn testkit_event_output_keeps_a_real_cause_called_no_cause() {
  for error in [
    Error::with_cause(NoCause, String::from("sample"), 0, "request failed"),
    Error::with_cause_name("NoCause", String::from("sample"), 0, "request failed"),
  ] {
    let text = EventSinkRegistry::text_of(&error);
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].starts_with("[ERROR] ") && lines[0].ends_with(" [sample] request failed"), "{text}");
    assert_eq!(lines.get(1), Some(&"NoCause"), "{text}");
    assert!(lines[2..].iter().any(|line| line.contains("with_cause")), "{text}");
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
