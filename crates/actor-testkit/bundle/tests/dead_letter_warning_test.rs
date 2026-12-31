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

//! Tests of the dead letter warnings the testkit prints.

use std::{process::Command, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LogLevel, Mdc, Warning};
use fraktor_testkit::{
  event_filter::{EventFilter, EventSinkRegistry},
  fraktorspec::FraktorSpec,
};

use std::env;
#[test]
fn testkit_dead_letter_warning_names_the_dead_letters_of_another_system() {
  let mut receiving = FraktorSpec::new("DeadLetterWarningSender");
  let sending = FraktorSpec::new("DeadLetterWarningSender");
  let recipient = receiving.system().dead_letters();
  let foreign_sender = sending.system().dead_letters();
  assert_eq!(recipient.path(), foreign_sender.path());

  let filters = [
    EventFilter::warning()
      .with_message(&format!("received dead letter from {foreign_sender}: foreign payload"))
      .with_occurrences(1),
    EventFilter::warning().with_message("received dead letter: local payload").with_occurrences(1),
  ];
  receiving.filter_events(&filters, |_| {
    recipient.tell("foreign payload", foreign_sender);
    recipient.tell("local payload", recipient.clone());
  });
}

#[test]
fn testkit_dead_letter_warning_matches_direct_and_routed_publications_once() {
  let mut spec = FraktorSpec::new("DeadLetterWarningSubscription");
  let dead_letters = spec.system().dead_letters();
  let stream = spec.system().event_stream();
  let filters = [
    EventFilter::warning().with_message("received dead letter: direct letter").with_occurrences(1),
    EventFilter::warning().with_message("received dead letter: routed letter").with_occurrences(1),
  ];
  spec.filter_events(&filters, |_| {
    stream.publish(DeadLetter::new("direct letter", dead_letters.clone(), dead_letters.clone()));
    dead_letters.tell("routed letter", dead_letters.clone());
  });
}

#[test]
fn testkit_dead_letter_warning_reaches_a_standalone_registry_once() {
  let system = ActorSystem::new("StandaloneDeadLetterWarning", Arc::new(ChannelBoundary::new()));
  let registry = Arc::new(EventSinkRegistry::new());
  system.set_event_sink(registry.clone());

  let warning = registry.arm(EventFilter::warning().with_message("received dead letter: standalone routed letter"));
  let dead_letters = system.dead_letters();
  dead_letters.tell("standalone routed letter", dead_letters.clone());

  assert_eq!(registry.matched(warning), 1);
}

#[test]
fn testkit_dead_letter_warning_prints_only_unfiltered_events() {
  const CHILD: &str = "FRAKTOR_DEAD_LETTER_WARNING_OUTPUT_CHILD";
  if env::var_os(CHILD).is_some() {
    exercise_warning_output();
    return;
  }

  let output = Command::new(env::current_exe().unwrap())
    .args(["--exact", "testkit_dead_letter_warning_prints_only_unfiltered_events", "--nocapture"])
    .env(CHILD, "1")
    .output()
    .unwrap();
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(output.status.success() && stdout.contains("1 passed"), "{stdout}\n{stderr}");
  assert_eq!(
    [
      stdout.matches("ordinary visible warning").count(),
      stdout.matches("received dead letter: letter visible warning").count()
    ],
    [1, 1],
    "ordinary events and the second dead letter warning must each print once:\n{stdout}"
  );
  for muted in ["ordinary muted warning", "letter muted at first stage", "letter muted at second stage"] {
    assert!(!stdout.contains(muted), "printed muted warning {muted}:\n{stdout}");
  }
  // The line, the class of the cause, and its frames (Logging.scala:1168-1173).
  let (_, boom) =
    stdout.split_once(" [sample] boom\nTestCause\n").unwrap_or_else(|| panic!("no stack trace:\n{stdout}"));
  assert!(boom.trim_start().starts_with("0: "), "the frames follow the class:\n{stdout}");
  // `DiagnosticError` has no time, no thread, and no stack trace.
  let diagnostic =
    "[ERROR] [AUDIT][] [] [sample][requestId:7][user:alice] request failed (DiagnosticCause: permission \
                    denied)\n";
  assert_eq!(stdout.matches(diagnostic).count(), 1, "expected {diagnostic:?} once in stdout:\n{stdout}");
}

fn exercise_warning_output() {
  let registry = EventSinkRegistry::new();
  registry.publish(&Error::with_cause_name("TestCause", "sample".into(), 0, "boom"));
  registry.publish(&DiagnosticError {
    mdc: Mdc::from([("requestId".into(), 7_i32.into()), ("user".into(), "alice".into())]),
  });
  let ordinary_filter = registry.arm(EventFilter::warning().with_message("ordinary muted warning"));
  registry.publish(&Warning::new("output regression".to_owned(), 0, "ordinary visible warning"));
  registry.publish(&Warning::new("output regression".to_owned(), 0, "ordinary muted warning"));
  assert_eq!(registry.matched(ordinary_filter), 1);

  let mut spec = FraktorSpec::new("DeadLetterWarningOutput");
  let dead_letters = spec.system().dead_letters();
  let filters = [
    EventFilter::warning().with_message("letter muted at first stage").with_occurrences(1),
    EventFilter::warning().with_message("received dead letter: letter muted at second stage").with_occurrences(1),
    EventFilter::info().with_occurrences(3),
  ];
  spec.filter_events(&filters, |_| {
    for text in ["letter visible warning", "letter muted at first stage", "letter muted at second stage"] {
      dead_letters.tell(text, dead_letters.clone());
    }
  });
}

struct DiagnosticError {
  mdc: Mdc,
}

impl LogEvent for DiagnosticError {
  fn level(&self) -> LogLevel {
    LogLevel::Error
  }

  fn log_source(&self) -> &str {
    "sample"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    Some("request failed")
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn marker_name(&self) -> Option<&str> {
    Some("AUDIT")
  }

  fn cause_name(&self) -> Option<&str> {
    Some("DiagnosticCause")
  }

  fn cause_message(&self) -> Option<&str> {
    Some("permission denied")
  }
}
