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
use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread;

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
use crate::event_filter::registry_of;
use crate::fraktorspec::FraktorSpec;
use crate::test_kit_extension::TestTimeFactor;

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

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// Runs an intercept with `filter` whose code ends while another thread still offers an event. The event
/// answers `behind` the end of that code, or only once the intercept is over. Returns the panic of the
/// intercept, if any.
fn intercept_beside_an_offer(filter: EventFilter, leeway: Duration, behind: Option<Duration>) -> Result<(), String> {
  let mut spec = FraktorSpec::new("InterceptBesideAnOffer");
  let registry = registry_of(spec.system()).expect("the registry of the spec");
  let (of_offer, source) = (registry.clone(), EventFilterSource::EventStream(spec.system().uid()));
  let ((enters, entered), (ends, ended)) = (mpsc::channel(), mpsc::channel::<()>());
  let offers = move || {
    of_offer.filter(
      &Asked::new(|| {
        enters.send(()).expect("the intercept waits for the event");
        match behind {
          | Some(pause) => thread::sleep(dilated(pause)),
          | None => ended.recv().expect("the intercept ends"),
        }
      }),
      source,
    )
  };
  let mut offer = None;
  let outcome = catch_unwind(AssertUnwindSafe(|| {
    registry.with_filters((&mut spec, FraktorSpec::system_mut), &[filter], dilated(leeway), |_| {
      offer = Some(thread::spawn(offers));
      entered.recv().expect("the event is asked for its level");
    });
  }));
  assert!(behind.is_some() || ends.send(()).is_ok(), "the event waits for the end of the intercept");
  offer.expect("the code of the intercept runs").join().expect("the event is offered");
  outcome.map_err(|panic| panic.downcast_ref::<String>().cloned().unwrap_or_default())
}

/// Pekko reads the count of a filter again until the leeway is over, so the
/// match of an event that is on its way still counts.
#[test]
fn an_intercept_counts_an_event_that_another_thread_still_offers() {
  let filter = EventFilter::warning().with_occurrences(1);
  let (leeway, behind) = (Duration::from_secs(10), Duration::from_millis(50));
  assert_eq!(intercept_beside_an_offer(filter, leeway, Some(behind)), Ok(()));
}

/// The event ends only after the intercept, which gives up at its leeway.
#[test]
fn an_intercept_does_not_wait_for_ever_for_an_event_of_another_thread() {
  let filter = EventFilter::warning().with_occurrences(1);
  let heard = intercept_beside_an_offer(filter, Duration::from_millis(20), None).expect_err("no event matches");
  assert!(heard.ends_with("but found 0\n  left: 0\n right: 1"), "{heard}");
}

/// A filter that checks no count is done at once (TestEventListener.scala:108-109).
#[test]
fn an_intercept_without_a_count_does_not_wait_for_an_event_of_another_thread() {
  let (started, leeway) = (Instant::now(), Duration::from_secs(5));
  assert_eq!(intercept_beside_an_offer(EventFilter::warning(), leeway, None), Ok(()));
  assert!(started.elapsed() < dilated(leeway), "the intercept waits for the event");
}

/// An event that is asked on this thread cannot end before the intercept in it.
#[test]
fn an_intercept_in_an_event_does_not_wait_for_that_event() {
  let mut spec = FraktorSpec::new("InterceptInItsEvent");
  let registry = registry_of(spec.system()).expect("the registry of the spec");
  let (source, leeway) = (EventFilterSource::EventStream(spec.system().uid()), dilated(Duration::from_secs(5)));
  let id = registry.arm_from(EventFilter::warning(), source);
  let started = Instant::now();
  let event = Asked::new(|| {
    registry.with_filters((&mut spec, FraktorSpec::system_mut), &[EventFilter::warning()], leeway, |_| ());
  });
  assert!(registry.filter(&event, source));
  assert!(started.elapsed() < leeway, "the intercept waits for its own event");
  assert_eq!(registry.matched(id), 1);
}

/// A warning that runs `on_level` once, as a filter asks for its level.
struct Asked<F> {
  on_level: Cell<Option<F>>,
  mdc: Mdc,
}

impl<F> Asked<F> {
  fn new(on_level: F) -> Self {
    Self { on_level: Cell::new(Some(on_level)), mdc: empty_mdc() }
  }
}

impl<F: FnOnce()> LogEvent for Asked<F> {
  fn level(&self) -> LogLevel {
    if let Some(on_level) = self.on_level.take() {
      on_level();
    }
    LogLevel::Warning
  }

  fn log_source(&self) -> &str {
    "asked"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    Some("asked")
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    None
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
