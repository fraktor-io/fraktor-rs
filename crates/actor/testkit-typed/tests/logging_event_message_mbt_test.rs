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

//! Replays `logging_event_message_contract.qnt` on the typed logging events.

// Replays crates/actor/testkit-typed/specs/interface/logging_event_message_contract.qnt (#1408)
// against `LoggingEvent::from_log_event` and `LoggingTestKit::matches`. Each step
// builds the kernel event the spec names and the test kit's conditions, and
// compares the converted message and the verdict with the spec's. The traces
// are written by scripts/quint_fixtures/logging_event_message.py.

use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, Error, LogEvent, LogLevel, Mdc};
use fraktor_testkit_typed::logging_test_kit::{LoggingEvent, LoggingTestKit};
use serde::Deserialize;

const SOURCE: &str = "pekko://LoggingEventMessageMbt/user/subject";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Level {
  Error,
  Warning,
  Info,
  Debug,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Text {
  Missing,
  Boom,
  Empty,
  Null,
}

impl Text {
  fn as_message(self) -> Option<&'static str> {
    match self {
      | Text::Missing => None,
      | Text::Boom => Some("boom"),
      | Text::Empty => Some(""),
      | Text::Null => Some("null"),
    }
  }

  fn of(message: Option<&str>) -> Self {
    match message {
      | None => Text::Missing,
      | Some("boom") => Text::Boom,
      | Some("") => Text::Empty,
      | Some("null") => Text::Null,
      | Some(other) => panic!("no text of the spec reads {other:?}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum CauseKind {
  Absent,
  NoCause,
  Real,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Needle {
  AnyText,
  ContainsEmpty,
  ContainsNull,
  ContainsBoom,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum PatternKind {
  AnyPattern,
  OnlyEmpty,
  OnlyNull,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum CustomKind {
  NoCustom,
  IsMissing,
  IsEmpty,
  IsNull,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelEvent {
  level: Level,
  message: Text,
  cause: CauseKind,
  cause_message: Text,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Kit {
  needle: Needle,
  pattern: PatternKind,
  custom: CustomKind,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Check {
  event: ModelEvent,
  kit: Kit,
  converted: Text,
  matched: bool,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  check: Check,
}

/// The kernel event a model event stands for, with the message, the cause and
/// the cause message the spec picks.
struct Event {
  model: ModelEvent,
  mdc: Mdc,
}

impl LogEvent for Event {
  fn level(&self) -> LogLevel {
    match self.model.level {
      | Level::Error => LogLevel::Error,
      | Level::Warning => LogLevel::Warning,
      | Level::Info => LogLevel::Info,
      | Level::Debug => LogLevel::Debug,
    }
  }

  fn log_source(&self) -> &str {
    SOURCE
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    self.model.message.as_message()
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    match self.model.cause {
      | CauseKind::Absent => None,
      | CauseKind::NoCause => Some(Error::NO_CAUSE_NAME),
      | CauseKind::Real => Some("IllegalStateException"),
    }
  }

  fn cause_message(&self) -> Option<&str> {
    self.model.cause_message.as_message()
  }
}

fn kit(model: Kit) -> LoggingTestKit {
  let kit = match model.needle {
    | Needle::AnyText => LoggingTestKit::empty(),
    | Needle::ContainsEmpty => LoggingTestKit::empty().with_message_contains(""),
    | Needle::ContainsNull => LoggingTestKit::empty().with_message_contains("null"),
    | Needle::ContainsBoom => LoggingTestKit::empty().with_message_contains("boom"),
  };
  let kit = match model.pattern {
    | PatternKind::AnyPattern => kit,
    | PatternKind::OnlyEmpty => kit.with_message_regex("^$"),
    | PatternKind::OnlyNull => kit.with_message_regex("^null$"),
  };
  match model.custom {
    | CustomKind::NoCustom => kit,
    | CustomKind::IsMissing => kit.with_custom(|event| event.message().is_none()),
    | CustomKind::IsEmpty => kit.with_custom(|event| event.message() == Some("")),
    | CustomKind::IsNull => kit.with_custom(|event| event.message() == Some("null")),
  }
}

/// What the test kit made of the step's event: the converted message and the
/// verdict.
fn observe(check: &Check) -> (Text, bool) {
  let converted = LoggingEvent::from_log_event(&Event { model: check.event, mdc: empty_mdc() });
  (Text::of(converted.message()), kit(check.kit).matches(&converted))
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs.into_iter().map(|(run, rows)| (run, serde_json::from_value(rows).expect("the rows of a run decode"))).collect()
}

/// The first step where the kit departs from `rows`, with what it observed.
fn diverges(rows: &[Row]) -> Option<(usize, (Text, bool))> {
  rows.iter().enumerate().find_map(|(step, row)| {
    let observed = observe(&row.check);
    (observed != (row.check.converted, row.check.matched)).then_some((step, observed))
  })
}

#[test]
fn logging_event_message_replays_every_run_of_the_spec() {
  let runs = runs(include_str!("logging_event_message_traces.json"));
  assert_eq!(runs.len(), 3, "every run of the spec is in the fixture");
  for (run, rows) in runs {
    assert_eq!(diverges(&rows), None, "run {run} follows the spec");
  }
}

#[test]
fn logging_event_message_rejects_each_mutant() {
  let original = runs(include_str!("logging_event_message_traces.json"));
  let mutants = [
    ("warning_leaves_out_no_cause", include_str!("logging_event_message_warning_leaves_out_no_cause_traces.json")),
    (
      "missing_error_converted_to_null",
      include_str!("logging_event_message_missing_error_converted_to_null_traces.json"),
    ),
    (
      "missing_read_as_null_in_matching",
      include_str!("logging_event_message_missing_read_as_null_in_matching_traces.json"),
    ),
    ("custom_sees_missing_as_empty", include_str!("logging_event_message_custom_sees_missing_as_empty_traces.json")),
  ];
  for (name, fixture) in mutants {
    let runs = runs(fixture);
    assert!(!runs.is_empty(), "mutant {name} holds a run");
    for (run, rows) in runs {
      let (_, spec) = original.iter().find(|(original_run, _)| *original_run == run).expect("the run of the spec");
      let departs = spec
        .iter()
        .zip(&rows)
        .position(|(spec, mutant)| spec.check != mutant.check)
        .expect("the mutant departs from the spec");
      let (step, observed) = diverges(&rows).expect("the test kit rejects the mutant");
      assert_eq!(step, departs, "{name}: {run}: the kit parts where the mutant departs ({})", rows[step].action);
      assert_eq!(observed, (spec[step].check.converted, spec[step].check.matched), "{name}: {run}: the spec's state");
    }
  }
}
