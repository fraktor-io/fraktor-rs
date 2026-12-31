// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/stateful_map_contract.qnt` on `AccumulateStage::stateful_map` between a sender and
//! a receiver that do only what the spec says.

use std::{
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes, dsl::Flow, error::StreamError, graph_ops::GraphFlow, operators::AccumulateStage,
  stage::CancellationStrategy, traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::Record,
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt},
  operator_bench::{Callback, Ending, OperatorBench, Sender as SenderEnd, Strategy},
};

const SPEC: &str = "specs/interface/stateful_map_contract.qnt";
const GOOD: u32 = 1;
const BAD: u32 = 0;
/// What a state leaves when it closes: this and its number.
const CLOSING: u32 = 100;

const RUNS: &[(&str, usize)] = &[
  ("completionEmitsTheClosingElementTest", 6),
  ("completionWaitsForTheDemandTest", 5),
  ("resumeKeepsTheStateTest", 5),
  ("restartWithoutAClosingElementTest", 5),
  ("restartEmitsTheClosingElementTest", 8),
  ("failedCreateKeepsTheClosingElementTest", 5),
  ("failedCreateWithoutAClosingElementTest", 3),
  ("failedCloseOnRestartTest", 3),
  ("failedFirstCreateTest", 2),
  ("stopEmitsTheClosingElementTest", 3),
  ("stopWithoutAClosingElementTest", 3),
  ("failedCloseOnStopTest", 3),
  ("upstreamFailureEmitsTheClosingElementTest", 5),
  ("failedCloseOnUpstreamFailureTest", 3),
  ("failedCloseOnCompletionTest", 5),
  ("cancellationClosesTheStateTest", 2),
  ("failedCloseOnCancellationTest", 4),
  ("cancellationBehindACompletionClosesOnceTest", 6),
  ("cancellationBehindAFailureClosesOnceTest", 3),
];

/// Each defect of the spec with the first field in which the operator differs from it.
const MUTANTS: &[(&str, &str)] = &[
  (
    "bugCreatesBeforeTheClosingElementTest",
    r#"step 4 SenderGives.got: expected [{"tag":"Mapped","value":1}], got [{"tag":"Mapped","value":1},{"tag":"Closing","value":1}]"#,
  ),
  (
    "bugFailedCreateTakesTheDemandTest",
    r#"step 2 SenderGives.recreatedBehind: expected {"tag":"NothingSent"}, got {"tag":"DemandSent"}"#,
  ),
  (
    "bugCreatesBeforeTheDemandTest",
    r#"step 2 SenderGives.recreatedBehind: expected {"tag":"NothingSent"}, got {"tag":"DemandSent"}"#,
  ),
  (
    "bugFailedCreateIsForgottenTest",
    r#"step 2 SenderGives.logs: expected [], got [{"tag":"StageError","value":{"tag":"OfCreate"}}]"#,
  ),
  ("bugClosesTheOldStateTwiceTest", "step 2 SenderGives.closed: expected 2, got 1"),
  (
    "bugCancelsBeforeTheCloseTest",
    r#"step 3 ReceiverLeaves.logs: expected [{"tag":"PostStopError","value":{"tag":"OfClose"}}], got [{"tag":"StageError","value":{"tag":"OfClose"}}]"#,
  ),
  (
    "bugCloseFailsWithoutALogTest",
    r#"step 2 SenderCompletes.logs: expected [], got [{"tag":"StageError","value":{"tag":"OfClose"}}]"#,
  ),
  ("bugLateCancelClosesAgainTest", "step 2 ReceiverLeaves.closed: expected 2, got 1"),
];

/// Which call of `create` throws.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Creation {
  Creates,
  FirstCreateThrows,
  SecondCreateThrows,
}

/// What the closing function does.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Close {
  LeavesElement,
  LeavesNothing,
  #[serde(rename = "CloseThrows")]
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Element {
  Mapped(u32),
  Closing(u32),
}

/// What a restart has signalled when it calls `create`.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Signal {
  NotRecreated,
  DemandSent,
  ElementSent,
  NothingSent,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Failure {
  #[serde(rename = "OfSender")]
  Sender,
  #[serde(rename = "OfFunction")]
  Function,
  #[serde(rename = "OfCreate")]
  Create,
  #[serde(rename = "OfClose")]
  Close,
}

impl Failure {
  fn of(message: &str) -> Self {
    [(OF_FUNCTION, Self::Function), (OF_CREATE, Self::Create), (OF_CLOSE, Self::Close)]
      .into_iter()
      .find_map(|(text, failure)| message.contains(text).then_some(failure))
      .unwrap_or_else(|| panic!("the spec has no such failure: {message}"))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Sender {
  Sending,
  Completed,
  Broken,
  Cancelled,
  CancelledWith(Failure),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotFailure(Failure),
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Log {
  #[serde(rename = "PreStartError")]
  PreStart(Failure),
  #[serde(rename = "StageError")]
  Stage(Failure),
  #[serde(rename = "PostStopError")]
  PostStop(Failure),
}

impl Log {
  fn of(record: &Record) -> Self {
    let moment = match &record.message {
      | text if text.starts_with("Error during preStart in [") => Self::PreStart,
      | text if text.starts_with("Error in stage [") => Self::Stage,
      | text if text.starts_with("Error during postStop in [") => Self::PostStop,
      | _ => panic!("the spec has no such log: {record:?}"),
    };
    moment(Failure::of(&record.message))
  }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  created: u32,
  closed: u32,
  asked: bool,
  got: Vec<Element>,
  sender: Sender,
  receiver: Receiver,
  logs: Vec<Log>,
  recreated_behind: Signal,
}

const OF_FUNCTION: &str = "the function failed";
const OF_CREATE: &str = "create failed";
const OF_CLOSE: &str = "the closing function failed";

/// How often the functions of the user made a state and closed one.
#[derive(Clone, Default)]
struct Calls {
  created: Arc<AtomicU32>,
  closed: Arc<AtomicU32>,
}

fn thrown<T>(text: &str) -> Result<T, StreamError> {
  Err(StreamError::from_message(text))
}

/// A stage whose state is its number. `callback` says whether its functions panic or return an error.
fn operator(callback: Callback, creation: Creation, close: Close, calls: &Calls) -> Flow<u32, u32, NotUsed> {
  let (created, closed) = (calls.created.clone(), calls.closed.clone());
  let create = move || {
    let throws = match creation {
      | Creation::Creates => false,
      | Creation::FirstCreateThrows => true,
      | Creation::SecondCreateThrows => created.load(Ordering::SeqCst) == 1,
    };
    if throws {
      return thrown(OF_CREATE);
    }
    Ok(created.fetch_add(1, Ordering::SeqCst) + 1)
  };
  let map = |state: &mut u32, element| if element == GOOD { Ok(*state) } else { thrown(OF_FUNCTION) };
  let on_complete = move |state| {
    closed.fetch_add(1, Ordering::SeqCst);
    match close {
      | Close::LeavesElement => Ok(Some(CLOSING + state)),
      | Close::LeavesNothing => Ok(None),
      | Close::Throws => thrown(OF_CLOSE),
    }
  };
  let stage = match callback {
    | Callback::ReturnsErr => AccumulateStage::try_stateful_map(create, map, on_complete),
    | Callback::Panics => AccumulateStage::stateful_map(
      move || create().unwrap_or_else(|error| panic!("{error}")),
      move |state, element| map(state, element).unwrap_or_else(|error| panic!("{error}")),
      move |state| on_complete(state).unwrap_or_else(|error| panic!("{error}")),
    ),
  };
  Flow::from_graph(GraphFlow::from_flow_stage(stage))
}

fn element_of(value: u32) -> Element {
  if value > CLOSING {
    Element::Closing(value - CLOSING)
  } else {
    Element::Mapped(value)
  }
}

/// The stream of a run once more, but its second `create` always throws and its cancel never comes. A stage does
/// not know beforehand whether `create` throws, so this one stops where every restart calls it, and its
/// neighbours have what the restart signalled before that call.
struct StoppedAtCreate(OperatorBench);

impl StoppedAtCreate {
  fn start(threads: bool, strategy: Strategy, callback: Callback, creation: Creation, close: Close) -> Self {
    let creation = if let Creation::Creates = creation { Creation::SecondCreateThrows } else { creation };
    let never = CancellationStrategy::after_delay(Duration::from_secs(3600), CancellationStrategy::FailStage);
    let operator =
      operator(callback, creation, close, &Calls::default()).add_attributes(Attributes::cancellation_strategy(never));
    Self(OperatorBench::start(threads, strategy, operator))
  }

  /// Whether the run goes on for this stream.
  fn is_open(&self) -> bool {
    self.0.ending().is_none()
  }

  fn signal(&self) -> Signal {
    let second_create_threw = self.0.logs().iter().map(Log::of).any(|log| log == Log::Stage(Failure::Create));
    if !second_create_threw {
      Signal::NotRecreated
    } else if self.0.asked() {
      Signal::DemandSent
    } else if self.0.got().last().is_some_and(|value| matches!(element_of(*value), Element::Closing(_))) {
      Signal::ElementSent
    } else {
      Signal::NothingSent
    }
  }
}

struct StatefulMap {
  callback: Callback,
  threads: bool,
  calls: Calls,
  bench: Option<OperatorBench>,
  stopped: Option<StoppedAtCreate>,
}

impl StatefulMap {
  fn new(callback: Callback, threads: bool) -> Self {
    Self { callback, threads, calls: Calls::default(), bench: None, stopped: None }
  }

  fn seen(&self) -> Seen {
    let bench = self.bench.as_ref().expect("a run starts with `Start`");
    let cancelled =
      || bench.cancel_cause().map_or(Sender::Cancelled, |cause| Sender::CancelledWith(Failure::of(&cause.to_string())));
    Seen {
      created: self.calls.created.load(Ordering::SeqCst),
      closed: self.calls.closed.load(Ordering::SeqCst),
      asked: bench.asked(),
      got: bench.got().into_iter().map(element_of).collect(),
      sender: match bench.sender() {
        | SenderEnd::Sending => Sender::Sending,
        | SenderEnd::Completed => Sender::Completed,
        | SenderEnd::Failed => Sender::Broken,
        | SenderEnd::Cancelled => cancelled(),
      },
      receiver: match bench.ending() {
        | None => Receiver::Receiving,
        | Some(Ending::Completed) => Receiver::GotCompletion,
        | Some(Ending::SenderFailed) => Receiver::GotFailure(Failure::Sender),
        | Some(Ending::Failed(error)) => Receiver::GotFailure(Failure::of(&error.to_string())),
        | Some(Ending::Left) => Receiver::Left,
      },
      logs: bench.logs().iter().map(Log::of).collect(),
      recreated_behind: self.stopped.as_ref().expect("a run starts with `Start`").signal(),
    }
  }
}

impl ReplayDriver for StatefulMap {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Start" => {
        self.calls = Calls::default();
        let (strategy, creation, close) = (pick(step, "strategy"), pick(step, "creation"), pick(step, "close"));
        let operator = operator(self.callback, creation, close, &self.calls);
        self.bench = Some(OperatorBench::start(self.threads, strategy, operator));
        self.stopped = Some(StoppedAtCreate::start(self.threads, strategy, self.callback, creation, close));
      },
      | "Idle" => {},
      | _ => {
        let element = || if pick(step, "good") { GOOD } else { BAD };
        self.bench.as_mut().expect("a run starts with `Start`").play(step, element);
        if let Some(stopped) = self.stopped.as_mut().filter(|stopped| stopped.is_open()) {
          stopped.0.play(step, element);
        }
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for StatefulMap {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StatefulMap> for Seen {
  fn from_driver(driver: &StatefulMap) -> QuintResult<Self> {
    driver.observe_state()
  }
}

const CALLBACKS: [Callback; 2] = [Callback::ReturnsErr, Callback::Panics];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stateful_map_replays_the_runs() {
  for callback in CALLBACKS {
    replay_mbt(SPEC, RUNS, || StatefulMap::new(callback, false));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stateful_map_replays_the_runs_on_threads() {
  for callback in CALLBACKS {
    replay_mbt(SPEC, RUNS, || StatefulMap::new(callback, true));
  }
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stateful_map_follows_the_cached_runs() {
  for callback in CALLBACKS {
    replay_cached_runs("stateful_map_contract", RUNS, || StatefulMap::new(callback, false));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stateful_map_rejects_the_mutants() {
  for callback in CALLBACKS {
    assert_rejects_run_mutants(SPEC, MUTANTS, || StatefulMap::new(callback, false));
  }
}
