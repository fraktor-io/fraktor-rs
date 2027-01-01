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

use std::{any, error::Error as StdError, fmt, io, path::Path, sync::Arc};

use fraktor_actor_kernel::kernel::actor::{
  logging::{Error, Warning},
  supervision::{ActorError, FailureCause},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::{
  event_filter::{EventFilter, EventSinkRegistry},
  fraktorspec::FraktorSpec,
  tests::{assert_invariant_rejects, assert_rejects_cached_mutants, assert_rejects_mutants, pick, run_mbt, MbtMutant},
};

const SPEC: &str = "specs/interface/event_filter_match_contract.qnt";
/// A seed whose walks let a filter take an ask timeout by each of its four classes, and whose walks of
/// each mutant differ from the implementation.
const SEED: &str = "0xcfc0641d";
const SAMPLES: usize = 64;
const STEPS: usize = 8;
const SUBJECT: &str = "pekko://EventFilterMatchMbt/user/subject";
const OTHER: &str = "pekko://EventFilterMatchMbt/user/other";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Level {
  Error,
  Warning,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Text {
  Missing,
  Boom,
  Null,
  Empty,
}

impl Text {
  fn as_message(self) -> Option<&'static str> {
    match self {
      | Text::Missing => None,
      | Text::Boom => Some("boom"),
      | Text::Null => Some("null"),
      | Text::Empty => Some(""),
    }
  }

  fn prefix(self) -> &'static str {
    match self {
      | Text::Boom => "bo",
      | Text::Null => "nu",
      | Text::Missing | Text::Empty => "",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Source {
  Subject,
  Other,
}

impl Source {
  fn path(self) -> &'static str {
    match self {
      | Source::Subject => SUBJECT,
      | Source::Other => OTHER,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum FilterSource {
  AnySource,
  OnlySubject,
  OnlyOther,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum CauseKind {
  NoCause,
  CalledNoCause,
  Killed,
  IllegalState,
  AskTimeout,
}

impl CauseKind {
  fn build_error(self, source: String, cause_message: Option<&'static str>, message: Option<&str>) -> Result<Error> {
    let text = message.unwrap_or("");
    let error = match (self, cause_message) {
      | (CauseKind::NoCause, None) => Error::new(source, 0, text),
      | (CauseKind::NoCause, Some(_)) => {
        return Err(io::Error::other("Error.NoCause carries no cause message").into());
      },
      | (CauseKind::CalledNoCause, None) => Error::with_cause_name("NoCause", source, 0, text),
      | (CauseKind::Killed, None) => Error::with_cause_name("ActorKilledException", source, 0, text),
      | (CauseKind::IllegalState, None) => Error::with_cause_name("IllegalStateException", source, 0, text),
      | (CauseKind::AskTimeout, None) => Error::with_cause_name("AskTimeoutException", source, 0, text),
      | (CauseKind::AskTimeout, Some(cause_text)) => {
        let failure = FailureCause::from_actor_error(ActorError::from(AskTimeoutCause(cause_text)));
        Error::with_failure_cause(&failure, source, 0, text)
      },
      | (CauseKind::CalledNoCause, Some(cause_text)) => {
        let failure = FailureCause::from_actor_error(ActorError::from(NoCause(cause_text)));
        Error::with_failure_cause(&failure, source, 0, text)
      },
      | (CauseKind::Killed, Some(cause_text)) => {
        let failure = FailureCause::from_actor_error(ActorError::from(KilledCause(cause_text)));
        Error::with_failure_cause(&failure, source, 0, text)
      },
      | (CauseKind::IllegalState, Some(cause_text)) => {
        let failure = FailureCause::from_actor_error(ActorError::from(IllegalStateCause(cause_text)));
        Error::with_failure_cause(&failure, source, 0, text)
      },
    };
    Ok(if message.is_none() { error.without_message() } else { error })
  }
}

/// A cause of the application that is only called like `Error.NoCause`.
#[derive(Debug)]
struct NoCause(&'static str);

impl fmt::Display for NoCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl StdError for NoCause {}

#[derive(Debug)]
struct KilledCause(&'static str);

impl fmt::Display for KilledCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl StdError for KilledCause {}

#[derive(Debug)]
struct IllegalStateCause(&'static str);

impl fmt::Display for IllegalStateCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl StdError for IllegalStateCause {}

#[derive(Debug)]
struct AskTimeoutCause(&'static str);

impl fmt::Display for AskTimeoutCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl StdError for AskTimeoutCause {}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum FilterCause {
  AnyCause,
  IsNoCause,
  IsCalledNoCause,
  IsKilled,
  IsIllegalState,
  IsAskTimeout,
  IsTimeout,
  IsException,
  IsNoStackTrace,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Mode {
  Exact,
  Prefix,
  AnyText,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelFilter {
  level: Level,
  source: FilterSource,
  cause: FilterCause,
  mode: Mode,
  text: Text,
}

impl ModelFilter {
  fn build(self) -> EventFilter {
    let filter = match (self.level, self.cause) {
      | (Level::Warning, _) => EventFilter::warning(),
      | (Level::Error, FilterCause::AnyCause | FilterCause::IsNoCause) => EventFilter::error(),
      | (Level::Error, FilterCause::IsCalledNoCause) => EventFilter::typed("NoCause"),
      | (Level::Error, FilterCause::IsKilled) => EventFilter::typed("ActorKilledException"),
      | (Level::Error, FilterCause::IsIllegalState) => EventFilter::typed("IllegalStateException"),
      | (Level::Error, FilterCause::IsAskTimeout) => EventFilter::typed("AskTimeoutException"),
      | (Level::Error, FilterCause::IsTimeout) => EventFilter::typed("TimeoutException"),
      | (Level::Error, FilterCause::IsException) => EventFilter::typed("Exception"),
      | (Level::Error, FilterCause::IsNoStackTrace) => EventFilter::typed("NoStackTrace"),
    };
    let filter = match self.source {
      | FilterSource::AnySource => filter,
      | FilterSource::OnlySubject => filter.with_source(SUBJECT),
      | FilterSource::OnlyOther => filter.with_source(OTHER),
    };
    match self.mode {
      | Mode::AnyText => filter,
      | Mode::Exact => filter.with_message(self.text.as_message().expect("a filter names a text")),
      | Mode::Prefix => filter.start(self.text.prefix()),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelEvent {
  level: Level,
  source: Source,
  message: Text,
  cause: CauseKind,
  cause_message: Text,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Check {
  event_filter: ModelFilter,
  event: ModelEvent,
  matched: bool,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct CheckState {
  state: Check,
}

struct World {
  spec: FraktorSpec,
  registry: Arc<EventSinkRegistry>,
  last: Option<Check>,
}

impl World {
  fn new() -> Self {
    let spec = FraktorSpec::new("EventFilterMatchMbt");
    spec.declare_cause_subclass(any::type_name::<NoCause>(), "NoCause");
    spec.declare_cause_subclass(any::type_name::<KilledCause>(), "ActorKilledException");
    spec.declare_cause_subclass(any::type_name::<IllegalStateCause>(), "IllegalStateException");
    spec.declare_cause_subclass(any::type_name::<AskTimeoutCause>(), "AskTimeoutException");
    let sink = spec.system().event_sink().expect("the spec system has an event sink");
    let registry =
      Arc::new(sink.as_any().downcast_ref::<EventSinkRegistry>().expect("the spec uses an EventSinkRegistry").clone());
    Self { spec, registry, last: None }
  }

  fn apply(&mut self, event_filter: ModelFilter, event: ModelEvent) -> Result {
    let id = self.registry.arm(event_filter.build());
    let stream = self.spec.system().event_stream();
    let source = event.source.path().to_string();
    match event.level {
      | Level::Warning => {
        let warning = match event.message.as_message() {
          | Some(text) => Warning::new(source, 0, text),
          | None => Warning::new(source, 0, "").without_message(),
        };
        stream.publish(warning);
      },
      | Level::Error => {
        let error = match event.cause.build_error(source, event.cause_message.as_message(), event.message.as_message())
        {
          | Ok(error) => error,
          | Err(err) => {
            self.registry.disarm(id);
            return Err(err);
          },
        };
        stream.publish(error);
      },
    }
    self.spec.system_mut().run_until_idle();
    let count = self.registry.matched(id);
    self.registry.disarm(id);
    assert!(count <= 1, "one published event can match at most once, got {count}");
    self.last = Some(Check { event_filter, event, matched: count == 1 });
    Ok(())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

#[derive(Default)]
struct MatchDriver(Option<World>);

impl State<MatchDriver> for CheckState {
  fn from_driver(driver: &MatchDriver) -> Result<Self> {
    let state =
      driver.0.as_ref().and_then(|world| world.last).ok_or_else(|| io::Error::other("no event has been checked"))?;
    Ok(Self { state })
  }
}

impl ReplayDriver for MatchDriver {
  type State = CheckState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let world = self.0.get_or_insert_with(World::new);
    match step.action_taken() {
      | "init" => world.apply(
        ModelFilter {
          level: Level::Warning,
          source: FilterSource::AnySource,
          cause: FilterCause::AnyCause,
          mode: Mode::AnyText,
          text: Text::Empty,
        },
        ModelEvent {
          level: Level::Warning,
          source: Source::Subject,
          message: Text::Empty,
          cause: CauseKind::NoCause,
          cause_message: Text::Missing,
        },
      ),
      | "step" => world.apply(
        ModelFilter {
          level: pick(step, "filterLevel")?,
          source: pick(step, "filterSource")?,
          cause: pick(step, "filterCause")?,
          mode: pick(step, "mode")?,
          text: pick(step, "filterText")?,
        },
        ModelEvent {
          level: pick(step, "eventLevel")?,
          source: pick(step, "source")?,
          message: pick(step, "message")?,
          cause: pick(step, "cause")?,
          cause_message: pick(step, "causeMessage")?,
        },
      ),
      | action => Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for MatchDriver {
  type State = CheckState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_filter_match_matches_quint_spec() {
  run_mbt("event_filter_match", SPEC, SEED, SAMPLES, STEPS, MatchDriver::default())
    .expect("EventFilter matches an event exactly when the spec does");
}

#[test]
fn event_filter_match_follows_the_cached_walks() {
  ItfRunner::replay_entry(
    Path::new(env!("CARGO_MANIFEST_DIR")),
    "event_filter_match_contract/init",
    MatchDriver::default(),
  )
  .expect("EventFilter matches an event exactly when the spec does");
}

/// The broken versions of the spec, each with the difference that the replay finds first.
fn mutants() -> [MbtMutant<CheckState>; 8] {
  [
    MbtMutant {
      name: "event_filter_reads_a_missing_message_as_empty",
      from: "if (text == log::Missing) log::Null else text",
      to: "if (text == log::Missing) log::Empty else text",
      at: "step",
      differs: |model, rust| {
        model.state.event_filter == rust.state.event_filter && model.state.matched != rust.state.matched
      },
    },
    MbtMutant {
      name: "event_filter_drops_the_no_stack_trace_rule",
      from: "      isError(eventFilter.level) and fastThrow(event),\n",
      to: "      false,\n",
      at: "step",
      differs: |model, rust| !model.state.matched && rust.state.matched,
    },
    MbtMutant {
      name: "event_filter_ignores_the_stack_trace",
      from: "event.message == log::Missing and event.causeMessage == log::Missing and noStackTrace(event.cause)",
      to: "event.message == log::Missing and event.causeMessage == log::Missing",
      at: "step",
      differs: |model, rust| model.state.matched && !rust.state.matched,
    },
    MbtMutant {
      name: "event_filter_checks_the_source_before_the_no_stack_trace_rule",
      from: "      isError(eventFilter.level) and fastThrow(event),\n",
      to: "      isError(eventFilter.level) and fastThrow(event) and sourceMatches(eventFilter, event),\n",
      at: "step",
      differs: |model, rust| !model.state.matched && rust.state.matched,
    },
    MbtMutant {
      name: "event_filter_takes_a_cause_called_no_cause_for_no_cause",
      from: "event.causeMessage == log::Missing and noStackTrace(event.cause)",
      to: "event.causeMessage == log::Missing and (noStackTrace(event.cause) or event.cause == CalledNoCause)",
      at: "step",
      differs: |model, rust| {
        model.state.event.cause == CauseKind::CalledNoCause && model.state.matched && !rust.state.matched
      },
    },
    MbtMutant {
      name: "event_filter_for_a_cause_called_no_cause_accepts_any_cause",
      from: "| IsCalledNoCause => event.cause == CalledNoCause",
      to: "| IsCalledNoCause => true",
      at: "step",
      differs: |model, rust| {
        model.state.event_filter.cause == FilterCause::IsCalledNoCause && model.state.matched && !rust.state.matched
      },
    },
    MbtMutant {
      name: "event_filter_drops_the_timeout_parent_of_an_ask_timeout",
      from: "    | IsTimeout => event.cause == AskTimeout\n    | IsException => Set(Killed, IllegalState, AskTimeout).contains(event.cause)\n",
      to: "    | IsTimeout => false\n    | IsException => Set(Killed, IllegalState).contains(event.cause)\n",
      at: "step",
      differs: |model, rust| {
        model.state.event.cause == CauseKind::AskTimeout
          && matches!(model.state.event_filter.cause, FilterCause::IsTimeout | FilterCause::IsException)
          && !model.state.matched
          && rust.state.matched
      },
    },
    // A cause without a message is known by its name alone, and its event tells that it is a
    // `NoStackTrace`. Only the hierarchy tells it of a cause of another type.
    MbtMutant {
      name: "event_filter_drops_the_no_stack_trace_parent_of_an_ask_timeout",
      from: "| IsNoStackTrace => noStackTrace(event.cause)",
      to: "| IsNoStackTrace =>\n      noStackTrace(event.cause) and (event.cause != AskTimeout or event.causeMessage == log::Missing)",
      at: "step",
      differs: |model, rust| {
        model.state.event.cause == CauseKind::AskTimeout
          && model.state.event_filter.cause == FilterCause::IsNoStackTrace
          && !model.state.matched
          && rust.state.matched
      },
    },
  ]
}

#[test]
fn event_filter_match_rejects_each_cached_mutant() {
  assert_rejects_cached_mutants::<MatchDriver>(SPEC, SEED, SAMPLES, STEPS, &mutants());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_filter_match_rejects_the_pre_null_matching() {
  let mutants = mutants();
  assert_rejects_mutants::<MatchDriver>(SPEC, SEED, SAMPLES, STEPS, &mutants);
  for mutant in &mutants {
    assert_invariant_rejects(SPEC, SEED, STEPS, mutant);
  }
}
