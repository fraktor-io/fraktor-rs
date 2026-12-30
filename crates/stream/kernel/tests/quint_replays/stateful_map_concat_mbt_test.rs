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

//! Replays `specs/interface/stateful_map_concat_contract.qnt` on `statefulMapConcat` between a sender and a
//! receiver that do only what the spec says.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::stateful_map_concat::{StatefulMapConcatAccumulator, StatefulMapConcatElements},
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/stateful_map_concat_contract.qnt";
const CALLBACK: &str = "the accumulator failed";
const SENDER: &str = "the sender failed";
const FIRST_OF_THE_LAST: u32 = 10;
const SECOND_OF_THE_LAST: u32 = 20;

const RUNS: &[(&str, usize)] = &[
  ("happyCaseTest", 9),
  ("restartTest", 6),
  ("resumeTest", 6),
  ("stopTest", 3),
  ("lastElementsTest", 5),
  ("lastElementsWaitForTheDemandTest", 4),
  ("completionLeavesTheIteratorTest", 4),
  ("completionWaitsForTheIteratorTest", 7),
  ("lastElementsFailOutsideTheCatchTest", 2),
  ("lastElementsAreAskedForAgainTest", 6),
  ("lastElementsFailAgainTest", 5),
  ("lastElementsFailAStopTest", 5),
  ("waitingLastElementFailsAResumeTest", 7),
  ("waitingLastElementFailsARestartTest", 4),
  ("resumeKeepsTheIteratorTest", 5),
  ("nextElementReplacesTheIteratorTest", 5),
  ("restartForgetsTheIteratorTest", 6),
  ("restartBehindTheEndKeepsTheAccumulatorTest", 6),
  ("iteratorFailsAStopTest", 4),
  ("brokenSenderTest", 4),
  ("receiverLeavesTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugRestartKeepsTheAccumulator",
    run: "restartTest",
    edits: &[("{ ...s, count: 0, lastCalls: 0, rest: [] }", "{ ...s, rest: [] }")],
    violates: ("aRestartForgets", "senderGives"),
    diverges: r#"restartTest step 5 SenderGives.got: expected [1,3], got [1,1]"#,
  },
  Mutant {
    name: "BugResumeForgetsTheAccumulator",
    run: "resumeTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => { ...restarted(s), asked: true }")],
    violates: ("aResumeKeepsTheCount", "receiverAsks"),
    diverges: r#"resumeTest step 5 SenderGives.got: expected [1,1], got [1,3]"#,
  },
  Mutant {
    name: "BugTurnsTheLastElementsAround",
    run: "lastElementsTest",
    edits: &[(
      "| TwoLast => [FIRST_OF_THE_LAST + s.count, SECOND_OF_THE_LAST + s.count]",
      "| TwoLast => [SECOND_OF_THE_LAST + s.count, FIRST_OF_THE_LAST + s.count]",
    )],
    violates: ("theLastElementsComeBeforeTheCompletion", "receiverAsks"),
    diverges: "lastElementsTest step 3 SenderCompletes.got: expected [21], got [11]",
  },
  Mutant {
    name: "BugCompletesBeforeTheIteratorEnds",
    run: "completionLeavesTheIteratorTest",
    edits: &[("if (hasNext(state)) closed else finishedOutsideTheCatch(closed)", "finishedOutsideTheCatch(closed)")],
    violates: ("nothingIsLeftAtTheCompletion", "senderCompletes"),
    diverges: r#"completionLeavesTheIteratorTest step 3 SenderCompletes.receiver: expected {"tag":"GotCompletion"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugResumeDoesNotAskTheSender",
    run: "resumeKeepsTheIteratorTest",
    edits: &[("| Resume => { ...s, asked: true }", "| Resume => s")],
    violates: ("aDemandReachesTheSender", "receiverAsks"),
    diverges: "resumeKeepsTheIteratorTest step 2 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugStopGoesOn",
    run: "stopTest",
    edits: &[("| Stop => ended(s, GotCallbackFailure)", "| Stop => { ...s, asked: true }")],
    violates: ("aStopFails", "senderGives"),
    diverges: "stopTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugCompletesOnAFailureOfTheLastElements",
    run: "lastElementsFailAgainTest",
    edits: &[("if (lastFails(s)) ended(s, GotCallbackFailure)", "if (lastFails(s)) ended(s, GotCompletion)")],
    violates: ("aCompletionFollowsTheSender", "senderCompletes"),
    diverges: r#"lastElementsFailAgainTest step 4 ReceiverAsks.receiver: expected {"tag":"GotCompletion"}, got {"tag":"GotCallbackFailure"}"#,
  },
  Mutant {
    name: "BugSupervisesAWaitingLastElement",
    run: "waitingLastElementFailsAResumeTest",
    edits: &[(
      "if (waitingBreaks(s)) ended(wanting, GotCallbackFailure)",
      "if (waitingBreaks(s)) supervisedBehindTheEnd(wanting)",
    )],
    violates: ("aWaitingFailureIsNotSupervised", "receiverAsks"),
    diverges: "waitingLastElementFailsAResumeTest step 6 ReceiverAsks.got: expected [1,1,11,11], got [1,1,11]",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

/// What the accumulator makes of an element. The sender gives its number.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Output {
  Nothing,
  One,
  Two,
  BreaksThenOne,
  OneBreaksOne,
  Throws,
}

const OUTPUTS: [Output; 6] =
  [Output::Nothing, Output::One, Output::Two, Output::BreaksThenOne, Output::OneBreaksOne, Output::Throws];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Tail {
  NoLast,
  TwoLast,
  LastThrows,
  LastThrowsOnce,
  LastBreaks,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Completed,
  Broken,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotCallbackFailure,
  GotSenderFailure,
  Left,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  given: u32,
  asked: bool,
  got: Vec<u32>,
  sender: Sender,
  receiver: Receiver,
}

fn failure() -> StreamError {
  StreamError::from_message(CALLBACK)
}

/// Counts its calls and emits the count.
struct Counter {
  last: Tail,
  count: u32,
  last_calls: u32,
}

impl StatefulMapConcatAccumulator<u32, u32> for Counter {
  fn apply(&mut self, element: u32) -> Result<StatefulMapConcatElements<u32>, StreamError> {
    self.count += 1;
    let count = self.count;
    let elements = match OUTPUTS[element as usize] {
      | Output::Nothing => vec![],
      | Output::One => vec![Ok(count)],
      | Output::Two => vec![Ok(count), Ok(count)],
      | Output::BreaksThenOne => vec![Err(failure()), Ok(count)],
      | Output::OneBreaksOne => vec![Ok(count), Err(failure()), Ok(count)],
      | Output::Throws => return Err(failure()),
    };
    Ok(Box::new(elements.into_iter()))
  }

  fn on_complete(&mut self) -> Result<StatefulMapConcatElements<u32>, StreamError> {
    self.last_calls += 1;
    let first = FIRST_OF_THE_LAST + self.count;
    let elements = match self.last {
      | Tail::NoLast => vec![],
      | Tail::TwoLast => vec![Ok(first), Ok(SECOND_OF_THE_LAST + self.count)],
      | Tail::LastBreaks => vec![Ok(first), Err(failure()), Ok(SECOND_OF_THE_LAST + self.count)],
      | Tail::LastThrowsOnce if self.last_calls > 1 => vec![Ok(first)],
      | Tail::LastThrows | Tail::LastThrowsOnce => return Err(failure()),
    };
    Ok(Box::new(elements.into_iter()))
  }
}

struct Bench {
  system: RestingSystem,
  sender: PortUser,
  receiver: PortUser,
  given: u32,
  sender_end: Option<Sender>,
  got: Arc<Mutex<Vec<u32>>>,
}

impl Bench {
  fn start(system: RestingSystem, strategy: Strategy, last: Tail) -> Self {
    let (sender, receiver, got) = (PortUser::default(), PortUser::default(), Arc::new(Mutex::new(Vec::new())));
    let decider = match strategy {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    };
    let elements = got.clone();
    let source = sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let sink = receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
    Source::from_graph(GraphFragment::from_stage(source))
      .stateful_map_concat_with(move || Counter { last, count: 0, last_calls: 0 })
      .add_attributes(Attributes::supervision_strategy(decider))
      .via(Flow::from_function(move |element: u32| {
        elements.lock().expect("elements").push(element);
        element
      }))
      .to(Sink::from_graph(GraphFragment::from_stage(sink)))
      .run(&system.materializer)
      .expect("a running stream");
    let mut bench = Self { system, sender, receiver, given: 0, sender_end: None, got };
    bench.system.rest();
    bench
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "ReceiverAsks" => self.receiver.act(Act::Ask),
      | "ReceiverLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => {
        self.given += 1;
        self.sender.act(Act::Give(pick::<Output>(step, "output") as u32));
      },
      | "SenderCompletes" => {
        self.sender_end = Some(Sender::Completed);
        self.sender.act(Act::Complete);
      },
      | "SenderBreaks" => {
        self.sender_end = Some(Sender::Broken);
        self.sender.act(Act::Fail(StreamError::from_message(SENDER)));
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let (sender, receiver) = (self.sender.sight(), self.receiver.sight());
    let failure = receiver.failure.as_ref().map(ToString::to_string);
    Seen {
      given: self.given,
      asked: sender.asked && sender.output_end.is_none(),
      got: self.got.lock().expect("elements").clone(),
      sender: match sender.output_end {
        | Some("cancelled") => Sender::Cancelled,
        | _ => self.sender_end.unwrap_or(Sender::Sending),
      },
      receiver: match (receiver.input_end, failure.as_deref()) {
        | (None, _) => Receiver::Receiving,
        | (Some("completed"), _) => Receiver::GotCompletion,
        | (Some("left"), _) => Receiver::Left,
        | (_, Some(CALLBACK)) => Receiver::GotCallbackFailure,
        | (_, Some(SENDER)) => Receiver::GotSenderFailure,
        | end => panic!("the spec has no such end: {end:?}"),
      },
    }
  }
}

struct MapConcat {
  threads: bool,
  bench: Option<Bench>,
}

impl MapConcat {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for MapConcat {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "strategy"), pick(step, "last")));
    } else {
      self.bench.as_mut().expect("a run starts with `Start`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Start`").seen())
  }
}

impl Driver for MapConcat {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<MapConcat> for Seen {
  fn from_driver(driver: &MapConcat) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for MapConcat {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stateful_map_concat_replays_the_runs() {
  replay_mbt(SPEC, RUNS, MapConcat::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stateful_map_concat_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, MapConcat::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stateful_map_concat_follows_the_cached_runs() {
  replay_cached_runs("stateful_map_concat_contract", RUNS, MapConcat::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn stateful_map_concat_follows_the_cached_runs_on_threads() {
  replay_cached_runs("stateful_map_concat_contract", RUNS, MapConcat::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stateful_map_concat_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, MapConcat::on_this_thread);
}
