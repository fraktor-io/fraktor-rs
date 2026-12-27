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

//! Replays `tracing_logger_message_contract.qnt` on `TracingLogger`.

// Replays crates/actor/bundle/specs/interface/tracing_logger_message_contract.qnt (#1408) on a
// system whose default logger is `TracingLogger`. Each step publishes the
// kernel event the spec names on the event stream and compares the `message`
// field the logger wrote with the spec's. The traces are written by
// scripts/quint_fixtures/tracing_logger_message.py.

mod support {
  mod captured_event;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use tracing_capture::TracingCapture;
}

use std::time::Duration;

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, Debug, Error, Info, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_testkit::fraktorspec::FraktorSpec;
use serde::Deserialize;
use support::{CapturedEvent, TracingCapture};

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
enum Level {
  Error,
  Warning,
  Info,
  Debug,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
enum Text {
  Missing,
  Boom,
  Empty,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
enum CauseKind {
  Absent,
  NoCause,
  Real,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Logged {
  #[serde(rename = "LoggedBoom")]
  Boom,
  #[serde(rename = "LoggedEmpty")]
  Empty,
  #[serde(rename = "LoggedNull")]
  Null,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelEvent {
  level: Level,
  message: Text,
  cause: CauseKind,
  cause_message: Text,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
struct Line {
  event: ModelEvent,
  logged: Logged,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  line: Line,
}

/// A cause named after Pekko's null object, as a warning can carry one.
#[derive(core::fmt::Debug)]
struct NoCause;

/// A cause without a message, named after the exception it stands for.
#[derive(core::fmt::Debug)]
struct IllegalStateException;

fn text(message: Text) -> &'static str {
  match message {
    | Text::Boom => "boom",
    | Text::Missing | Text::Empty => "",
  }
}

fn failure(cause_message: Text) -> FailureCause {
  FailureCause::from_actor_error(ActorError::message(text(cause_message)))
}

/// Publishes the kernel event `model` stands for, built through the public
/// API, with `source` as its source.
fn publish(stream: &EventStream, model: ModelEvent, source: &str) {
  let missing = model.message == Text::Missing;
  let message = text(model.message);
  let source = source.to_owned();
  match model.level {
    | Level::Error => {
      let event = match (model.cause, model.cause_message) {
        | (CauseKind::Absent, _) => Error::new(source, 0, message),
        | (CauseKind::NoCause, _) => Error::with_cause_name(Error::NO_CAUSE_NAME, source, 0, message),
        | (CauseKind::Real, Text::Missing) => Error::with_cause_name("IllegalStateException", source, 0, message),
        | (CauseKind::Real, cause_message) => Error::with_failure_cause(&failure(cause_message), source, 0, message),
      };
      stream.publish(if missing { event.without_message() } else { event });
    },
    | Level::Warning => {
      let event = match (model.cause, model.cause_message) {
        | (CauseKind::Absent, _) => Warning::new(source, 0, message),
        | (CauseKind::NoCause, _) => Warning::with_cause(NoCause, source, 0, message, empty_mdc()),
        | (CauseKind::Real, Text::Missing) => {
          Warning::with_cause(IllegalStateException, source, 0, message, empty_mdc())
        },
        | (CauseKind::Real, cause_message) => Warning::with_failure_cause(&failure(cause_message), source, 0, message),
      };
      stream.publish(if missing { event.without_message() } else { event });
    },
    | Level::Info => {
      let event = Info::new(source, 0, message);
      stream.publish(if missing { event.without_message() } else { event });
    },
    | Level::Debug => {
      let event = Debug::new(source, 0, message);
      stream.publish(if missing { event.without_message() } else { event });
    },
  }
}

fn logged(message: &str) -> Logged {
  match message {
    | "boom" => Logged::Boom,
    | "" => Logged::Empty,
    | "null" => Logged::Null,
    | other => panic!("the spec logs no message {other:?}"),
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  error_takes_the_real_cause_message_test: Vec<Row>,
  #[serde(default)]
  warning_takes_any_cause_message_test: Vec<Row>,
  #[serde(default)]
  info_and_debug_write_null_test: Vec<Row>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let traces: Traces = itf::from_str(json).expect("the Quint fixture decodes");
  [
    ("errorTakesTheRealCauseMessageTest", traces.error_takes_the_real_cause_message_test),
    ("warningTakesAnyCauseMessageTest", traces.warning_takes_any_cause_message_test),
    ("infoAndDebugWriteNullTest", traces.info_and_debug_write_null_test),
  ]
  .into_iter()
  .filter(|(_, rows)| !rows.is_empty())
  .collect()
}

/// The first step of `rows` where the logger writes another message than the
/// spec, with the message it wrote.
fn diverges(name: &str, run: &str, rows: &[Row]) -> Option<(usize, Logged)> {
  let capture = TracingCapture::install();
  let mut spec = FraktorSpec::new("TracingLoggerMessageMbt");
  let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
  spec.system().event_stream().start_default_loggers(&[logger], LogLevel::Debug).expect("the loggers start");
  let stream = spec.system().event_stream();
  let mut found = None;
  for (step, row) in rows.iter().enumerate() {
    let source = format!("{name}-{run}-{step}");
    publish(&stream, row.line.event, &source);
    let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(source.as_str());
    spec.await_cond(|| !capture.events(pick).is_empty(), Duration::from_secs(5));
    let written = capture.events(pick).remove(0);
    let level = match row.line.event.level {
      | Level::Error => tracing_core::Level::ERROR,
      | Level::Warning => tracing_core::Level::WARN,
      | Level::Info => tracing_core::Level::INFO,
      | Level::Debug => tracing_core::Level::DEBUG,
    };
    assert_eq!((written.level, written.target.as_str()), (level, source.as_str()), "{name}: {run}: step {step}");
    assert!(written.names().contains(&"message"), "{name}: {run}: step {step} writes a message field");
    let observed = logged(written.field("message").expect("the logger writes a message"));
    if observed != row.line.logged {
      found = Some((step, observed));
      break;
    }
  }
  spec.terminate();
  found
}

#[test]
fn tracing_logger_message_replays_every_run_of_the_spec() {
  let runs = runs(include_str!("tracing_logger_message_traces.json"));
  assert_eq!(runs.len(), 3, "every run of the spec is in the fixture");
  for (run, rows) in runs {
    assert_eq!(diverges("spec", run, &rows), None, "run {run} follows the spec");
  }
}

#[test]
fn tracing_logger_message_rejects_each_mutant() {
  let original = runs(include_str!("tracing_logger_message_traces.json"));
  let mutants = [
    ("missing_message_logged_empty", include_str!("tracing_logger_message_missing_message_logged_empty_traces.json")),
    ("error_ignores_cause_message", include_str!("tracing_logger_message_error_ignores_cause_message_traces.json")),
    ("warning_ignores_cause_message", include_str!("tracing_logger_message_warning_ignores_cause_message_traces.json")),
  ];
  for (name, fixture) in mutants {
    let runs = runs(fixture);
    assert!(!runs.is_empty(), "mutant {name} holds a run");
    for (run, rows) in runs {
      let (_, spec) = original.iter().find(|(original_run, _)| *original_run == run).expect("the run of the spec");
      let departs = spec
        .iter()
        .zip(&rows)
        .position(|(spec, mutant)| spec.line != mutant.line)
        .expect("the mutant departs from the spec");
      let (step, observed) = diverges(name, run, &rows).expect("the logger rejects the mutant");
      assert_eq!(step, departs, "{name}: {run}: the logger parts where the mutant departs ({})", rows[step].action);
      assert_eq!(observed, spec[step].line.logged, "{name}: {run}: the spec's message");
    }
  }
}
