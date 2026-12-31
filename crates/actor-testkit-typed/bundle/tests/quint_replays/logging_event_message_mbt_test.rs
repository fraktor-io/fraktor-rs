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

//! Replays crates/actor-testkit-typed/bundle/specs/interface/logging_event_message_contract.qnt (#1408, #3877)
//! on `LoggingEvent::from_log_event` and `LoggingTestKit::matches`: each step
//! builds the kernel event and the test kit that the spec picks, and the
//! converted message, the cause with its message, and the verdict must be those
//! of the spec.

use std::io;

use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, Error, LogEvent, LogLevel, Mdc};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::logging_test_kit::{LoggingEvent, LoggingTestKit};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "specs/interface/logging_event_message_contract.qnt";
const STEPS: usize = 5;
const SOURCE: &str = "pekko://LoggingEventMessageMbt/user/subject";

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Level {
  Error,
  Warning,
  Info,
  Debug,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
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

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum CauseKind {
  Absent,
  NoCause,
  Real,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Needle {
  AnyText,
  ContainsEmpty,
  ContainsNull,
  ContainsBoom,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum PatternKind {
  AnyPattern,
  OnlyEmpty,
  OnlyNull,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum CustomKind {
  NoCustom,
  IsMissing,
  IsEmpty,
  IsNull,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelEvent {
  level: Level,
  message: Text,
  cause: CauseKind,
  cause_message: Text,
}

#[derive(Clone, Copy, Deserialize)]
struct Kit {
  needle: Needle,
  pattern: PatternKind,
  custom: CustomKind,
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

/// The cause a test sees on the converted event.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Throwable {
  NoThrowable,
  Thrown { message: Text },
}

impl Throwable {
  fn of(event: &LoggingEvent) -> Self {
    match (event.cause_name(), event.cause_message()) {
      | (Some(_), message) => Throwable::Thrown { message: Text::of(message) },
      | (None, None) => Throwable::NoThrowable,
      | (None, Some(message)) => panic!("an event without a cause has the cause message {message:?}"),
    }
  }
}

/// What a test sees of the event of a step.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct Observed {
  converted: Text,
  throwable: Throwable,
  matched: bool,
}

#[derive(Default)]
struct LoggingEvents {
  observed: Option<Observed>,
}

impl LoggingEvents {
  fn convert(&mut self, model: ModelEvent, conditions: Kit) {
    let event = LoggingEvent::from_log_event(&Event { model, mdc: empty_mdc() });
    self.observed = Some(Observed {
      converted: Text::of(event.message()),
      throwable: Throwable::of(&event),
      matched: kit(conditions).matches(&event),
    });
  }
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for LoggingEvents {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.convert(
        ModelEvent { level: Level::Info, message: Text::Boom, cause: CauseKind::Absent, cause_message: Text::Missing },
        Kit { needle: Needle::AnyText, pattern: PatternKind::AnyPattern, custom: CustomKind::NoCustom },
      ),
      | action if action == "convert" || action.starts_with("mutant") => {
        self.convert(pick(step, "event")?, pick(step, "kit")?);
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LoggingEvents {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<LoggingEvents> for Observed {
  fn from_driver(driver: &LoggingEvents) -> Result<Self> {
    Ok(driver.observed.ok_or_else(|| io::Error::other("a walk starts with `init`"))?)
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let (recorder, walks) = Recorder::over(LoggingEvents::default());
  let config = Config {
    test_name: format!("logging_event_message {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.divergences.is_empty(), "the test kit diverges at {:?}", walks.divergences);
  assert_eq!(walks.actions, ["init", "convert"].map(str::to_owned).into(), "the walks take every action");
}

/// Each broken model must part from the test kit at its own step alone: in the
/// converted message, in the cause, or in the verdict on a message that is
/// missing.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, mutant, field) in [
    ("mutantStepWarningLeavesOutNoCause", "mutantWarningLeavesOutNoCause", "converted"),
    ("mutantStepMissingErrorConvertedToNull", "mutantMissingErrorConvertedToNull", "converted"),
    ("mutantStepThrowableLosesItsMessage", "mutantThrowableLosesItsMessage", "throwable"),
    ("mutantStepErrorThrowsNoCause", "mutantErrorThrowsNoCause", "throwable"),
    ("mutantStepMissingReadAsNullInMatching", "mutantMissingReadAsNullInMatching", "matched"),
    ("mutantStepCustomSeesMissingAsEmpty", "mutantCustomSeesMissingAsEmpty", "matched"),
  ] {
    let divergence = (mutant.to_owned(), vec![field.to_owned()]);
    assert_eq!(replay(walk, mode).divergences, [divergence].into(), "{walk} parts at `{mutant}` in `{field}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logging_event_message_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logging_event_message_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn logging_event_message_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn logging_event_message_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
