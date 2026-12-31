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

//! Replays crates/actor/bundle/specs/interface/tracing_logger_message_contract.qnt (#1408, #3931)
//! on a system whose default logger is `TracingLogger`: each step publishes the
//! event that the spec picks on the event stream, and the fields `message` and
//! `cause` that the logger writes must be those of the spec.

mod support {
  mod captured_event;
  mod replay_trail;
  mod tracing_capture;

  pub(super) use captured_event::CapturedEvent;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use tracing_capture::TracingCapture;
}

use std::{cell::RefCell, rc::Rc, time::Duration};

use fraktor_actor::adaptor::TracingLogger;
use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{empty_mdc, Debug, Error, Info, LogLevel, Warning},
    supervision::{ActorError, FailureCause},
    Props,
  },
  event::EventStream,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;
use support::{differences_after, CapturedEvent, Compared, Differences, Fields, TracingCapture, Trail};

const SPEC: &str = "specs/interface/tracing_logger_message_contract.qnt";
const MODEL: &str = "tracing_logger_message_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (10, 30);
/// The same for the walks that end soon, at the step of a broken model.
const MUTANT_WALKS: (usize, usize) = (5, 10);
/// The logger name of every event. Each name of its own takes one of the
/// callsites that the logger makes at most.
const LOGGER_NAME: &str = "TracingLoggerMessageMbt";

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Level {
  Error,
  Warning,
  Info,
  Debug,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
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
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum CauseKind {
  Absent,
  NoCause,
  Real,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelEvent {
  level: Level,
  message: Text,
  cause: CauseKind,
  cause_message: Text,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Logged {
  #[serde(rename = "LoggedBoom")]
  Boom,
  #[serde(rename = "LoggedEmpty")]
  Empty,
  #[serde(rename = "LoggedNull")]
  Null,
}

impl Logged {
  fn of(message: &str) -> Self {
    match message {
      | "boom" => Logged::Boom,
      | "" => Logged::Empty,
      | "null" => Logged::Null,
      | other => panic!("the spec logs no message {other:?}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Throwable {
  NoThrowable,
  Thrown { message: Text },
}

impl Throwable {
  /// Reads the field `cause`: `<name>: <message>`, or the name alone.
  fn of(cause: Option<&str>) -> Self {
    let Some(cause) = cause else { return Throwable::NoThrowable };
    let message = match cause.split_once(": ").map(|(_, message)| message) {
      | None => Text::Missing,
      | Some("boom") => Text::Boom,
      | Some("") => Text::Empty,
      | Some("null") => Text::Null,
      | Some(other) => panic!("no cause of the spec has the message {other:?}"),
    };
    Throwable::Thrown { message }
  }
}

/// The two fields that the logger wrote for the event of a step.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Observed {
  logged: Logged,
  throwable: Throwable,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("logged", format!("{:?}", self.logged)), ("throwable", format!("{:?}", self.throwable))]
  }
}

/// A cause named after Pekko's null object, as a warning can carry one.
#[derive(core::fmt::Debug)]
struct NoCause;

/// A cause without a message, named after the exception it stands for.
#[derive(core::fmt::Debug)]
struct IllegalStateException;

fn failure(cause_message: &str) -> FailureCause {
  FailureCause::from_actor_error(ActorError::message(cause_message))
}

/// Publishes the kernel event `model` stands for, built through the public
/// API, with `source` as its source.
fn publish(stream: &EventStream, model: ModelEvent, source: String) {
  let missing = model.message.as_message().is_none();
  let message = model.message.as_message().unwrap_or_default();
  let name = String::from(LOGGER_NAME);
  match model.level {
    | Level::Error => {
      let event = match (model.cause, model.cause_message.as_message()) {
        | (CauseKind::Absent, _) => Error::new(source, 0, message),
        | (CauseKind::NoCause, _) => Error::with_cause_name(Error::NO_CAUSE_NAME, source, 0, message),
        | (CauseKind::Real, None) => Error::with_cause_name("IllegalStateException", source, 0, message),
        | (CauseKind::Real, Some(text)) => Error::with_failure_cause(&failure(text), source, 0, message),
      }
      .with_logger_name(name);
      stream.publish(if missing { event.without_message() } else { event });
    },
    | Level::Warning => {
      let event = match (model.cause, model.cause_message.as_message()) {
        | (CauseKind::Absent, _) => Warning::new(source, 0, message),
        | (CauseKind::NoCause, _) => Warning::with_cause(NoCause, source, 0, message, empty_mdc()),
        | (CauseKind::Real, None) => Warning::with_cause(IllegalStateException, source, 0, message, empty_mdc()),
        | (CauseKind::Real, Some(text)) => Warning::with_failure_cause(&failure(text), source, 0, message),
      }
      .with_logger_name(name);
      stream.publish(if missing { event.without_message() } else { event });
    },
    | Level::Info => {
      let event = Info::new(source, 0, message).with_logger_name(name);
      stream.publish(if missing { event.without_message() } else { event });
    },
    | Level::Debug => {
      let event = Debug::new(source, 0, message).with_logger_name(name);
      stream.publish(if missing { event.without_message() } else { event });
    },
  }
}

/// A system whose default logger is `TracingLogger`.
struct Logging {
  spec: FraktorSpec,
  probe: TestProbe,
  capture: &'static TracingCapture,
  /// The start of the source of every event, which no other replay has.
  walks: String,
  events: usize,
  observed: Option<Observed>,
  trail: Rc<RefCell<Trail>>,
}

impl Logging {
  fn new(walks: String, trail: Rc<RefCell<Trail>>) -> Self {
    let capture = TracingCapture::install();
    let mut spec = FraktorSpec::new("TracingLoggerMessageMbt");
    let logger = spec.system_mut().actor_of(Props::new(TracingLogger::new));
    spec.system().event_stream().start_default_loggers(&[logger], LogLevel::Debug).expect("the loggers start");
    let probe = TestProbe::new(spec.system_mut());
    Self { spec, probe, capture, walks, events: 0, observed: None, trail }
  }

  fn log(&mut self, model: ModelEvent) {
    self.events += 1;
    let source = format!("{}-{}", self.walks, self.events);
    publish(&self.spec.system().event_stream(), model, source.clone());
    let capture = self.capture;
    let pick = |event: &CapturedEvent| event.field("pekkoSource") == Some(source.as_str());
    self.probe.await_cond_every(
      || !capture.events(pick).is_empty(),
      Duration::from_secs(5),
      Duration::from_millis(1),
      "the logger writes the event",
    );
    let written = capture.events(pick).remove(0);
    let level = match model.level {
      | Level::Error => tracing_core::Level::ERROR,
      | Level::Warning => tracing_core::Level::WARN,
      | Level::Info => tracing_core::Level::INFO,
      | Level::Debug => tracing_core::Level::DEBUG,
    };
    assert_eq!((written.level, written.target.as_str()), (level, LOGGER_NAME), "{source}");
    assert_eq!(written.names().iter().filter(|name| **name == "message").count(), 1, "{source} has one message");
    self.observed = Some(Observed {
      logged: Logged::of(written.field("message").expect("the logger writes a message")),
      throwable: Throwable::of(written.field("cause")),
    });
  }
}

impl Drop for Logging {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

impl ReplayDriver for Logging {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    let model = match action {
      | "init" => {
        ModelEvent { level: Level::Info, message: Text::Boom, cause: CauseKind::Absent, cause_message: Text::Missing }
      },
      | action if action == "log" || action.starts_with("mutant") => {
        ModelEvent::deserialize(step.nondet_pick("event").expect("each step picks an event").clone())?
      },
      | other => panic!("the replay has no action {other}"),
    };
    self.log(model);
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(self.observed.expect("a walk starts with init"), &self.trail))
  }
}

impl State<Logging> for Compared<Observed> {
  fn from_driver(driver: &Logging) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Logging {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`, and returns where the logger leaves the model.
fn replay(step: &str, walks: (usize, usize), mode: ReplayMode) -> Differences {
  let trail = Rc::<RefCell<Trail>>::default();
  let driver = Logging::new(format!("{step}-{mode:?}"), Rc::clone(&trail));
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(walks.0),
      max_steps: Some(walks.1),
      seed: "0x3931".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, walks.0 * (walks.1 + 1), "{step}: every step of every walk is replayed");
  differences
}

fn assert_matches_the_model(mode: ReplayMode) {
  assert_eq!(replay("step", WALKS, mode), Differences::new(), "the logger leaves the model");
}

/// Each broken model must part from the logger at its own step alone, in the
/// one field that it breaks. A difference has the value of the model first.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, mutant, difference) in [
    ("mutantStepMissingMessageLoggedEmpty", "mutantMissingMessageLoggedEmpty", ("logged", "Empty", "Null")),
    ("mutantStepErrorIgnoresCauseMessage", "mutantErrorIgnoresCauseMessage", ("logged", "Null", "Boom")),
    ("mutantStepWarningIgnoresCauseMessage", "mutantWarningIgnoresCauseMessage", ("logged", "Null", "Boom")),
    (
      "mutantStepWarningLeavesOutNoCause",
      "mutantWarningLeavesOutNoCause",
      ("throwable", "NoThrowable", "Thrown { message: Missing }"),
    ),
    (
      "mutantStepErrorThrowsNoCause",
      "mutantErrorThrowsNoCause",
      ("throwable", "Thrown { message: Missing }", "NoThrowable"),
    ),
  ] {
    let expected = differences_after(mutant, &[difference]);
    assert_eq!(replay(walk, MUTANT_WALKS, mode), expected, "{walk} parts at `{mutant}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tracing_logger_message_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tracing_logger_message_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn tracing_logger_message_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn tracing_logger_message_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
