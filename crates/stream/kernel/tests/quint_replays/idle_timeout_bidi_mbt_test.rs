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

//! Replays `specs/interface/idle_timeout_bidi_contract.qnt` on `BidiFlow::bidirectional_idle_timeout`, in a
//! running stream on a clock that the test moves.

use std::{collections::BTreeMap, time::Duration};

use fraktor_stream_kernel::{
  async_time::timers::{StreamTimeoutError, StreamTimeoutKind},
  kernel::{
    dsl::RunnableGraph,
    error::StreamError,
    graph_ops::{BidiFlow, GraphDsl},
    shape::{FlowShape, Inlet, Outlet},
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/idle_timeout_bidi_contract.qnt";

const HALF_A_SECOND: Duration = Duration::from_millis(500);
const TIMEOUT: Duration = Duration::from_secs(2);
const FAILURE: &str = "the sender failed";

const RUNS: &[(&str, usize)] = &[
  ("elementsPassInBothDirectionsTest", 9),
  ("oneWayTrafficIsEnoughTest", 16),
  ("eitherDirectionPostponesTheTimeoutTest", 23),
  ("aFailureOfTheUpperSenderReachesAllTest", 2),
  ("aFailureOfTheLowerSenderReachesAllTest", 3),
  ("theDeadlineCountsFromTheStartTest", 9),
  ("bothSendersCompleteBeforeTheTimeoutTest", 6),
  ("oneOpenDirectionTimesOutTest", 8),
  ("aCancelLeavesTheOtherDirectionTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugATimeoutLooksLikeAFailureOfTheSender",
    run: "oneOpenDirectionTimesOutTest",
    edits: &[("untilCheck: INTERVAL }, TimedOut)", "untilCheck: INTERVAL }, SenderFailed)")],
    violates: ("aFailureHasItsCause", "timePasses"),
    diverges: "oneOpenDirectionTimesOutTest step 7 TimePasses.lower: expected {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"GotFailure\",\"value\":{\"tag\":\"SenderFailed\"}},\"sender\":{\"tag\":\"Cancelled\"}}, got {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"GotFailure\",\"value\":{\"tag\":\"TimedOut\"}},\"sender\":{\"tag\":\"Cancelled\"}}",
  },
  Mutant {
    name: "BugACancelLeavesTheSender",
    run: "aCancelLeavesTheOtherDirectionTest",
    edits: &[("sender: Cancelled, receiver: Left }", "sender: Sending, receiver: Left }")],
    violates: ("completionAndCancelStayInTheirDirection", "receiverCancels"),
    diverges: "aCancelLeavesTheOtherDirectionTest step 2 ReceiverCancels.lower: expected {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"Left\"},\"sender\":{\"tag\":\"Sending\"}}, got {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"Left\"},\"sender\":{\"tag\":\"Cancelled\"}}",
  },
  Mutant {
    name: "BugACompletionEndsBothDirections",
    run: "elementsPassInBothDirectionsTest",
    edits: &[
      (
        "channels: s.channels.setBy(d, one => { ...one, asked: false, sender: Completed, receiver: GotCompletion }),",
        "channels: DIRECTIONS.mapBy(other => {\n      ...s.channels.get(other),\n      asked: false,\n      sender: if (other == d) Completed else Cancelled,\n      receiver: GotCompletion,\n    }),",
      ),
      ("\n    .then(receiverAsks(Lower)).then(senderGives(Lower)).then(senderCompletes(Lower)).expect(not(runs(state)) and invariant)", ""),
    ],
    violates: ("completionAndCancelStayInTheirDirection", "senderCompletes"),
    diverges: "elementsPassInBothDirectionsTest step 5 SenderCompletes.lower: expected {\"asked\":false,\"got\":1,\"receiver\":{\"tag\":\"GotCompletion\"},\"sender\":{\"tag\":\"Cancelled\"}}, got {\"asked\":false,\"got\":1,\"receiver\":{\"tag\":\"Receiving\"},\"sender\":{\"tag\":\"Sending\"}}",
  },
  Mutant {
    name: "BugAFailureStaysInItsDirection",
    run: "aFailureOfTheUpperSenderReachesAllTest",
    edits: &[(
      "failsAll({ ...s, channels: s.channels.setBy(d, one => { ...one, sender: Failed }) }, SenderFailed)",
      "{ ...s, channels: s.channels.setBy(d, one =>\n      { ...one, asked: false, sender: Failed, receiver: GotFailure(SenderFailed) }) }",
    )],
    violates: ("aFailureReachesBothDirections", "senderFails"),
    diverges: "aFailureOfTheUpperSenderReachesAllTest step 1 SenderFails.lower: expected {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"Receiving\"},\"sender\":{\"tag\":\"Sending\"}}, got {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"GotFailure\",\"value\":{\"tag\":\"SenderFailed\"}},\"sender\":{\"tag\":\"Cancelled\"}}",
  },
  Mutant {
    name: "BugTheTimeoutNeverComes",
    run: "oneOpenDirectionTimesOutTest",
    edits: &[("failsAll({ ...later, untilCheck: INTERVAL }, TimedOut)", "{ ...later, untilCheck: INTERVAL }")],
    violates: ("idlenessEndsInTime", "timePasses"),
    diverges: "oneOpenDirectionTimesOutTest step 7 TimePasses.lower: expected {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"Receiving\"},\"sender\":{\"tag\":\"Sending\"}}, got {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"GotFailure\",\"value\":{\"tag\":\"TimedOut\"}},\"sender\":{\"tag\":\"Cancelled\"}}",
  },
  Mutant {
    name: "BugTheDeadlineItselfIsTooLate",
    run: "theDeadlineCountsFromTheStartTest",
    edits: &[
      ("if (later.idle > TIMEOUT)", "if (later.idle >= TIMEOUT)"),
      ("5.reps(_ => timePasses)).expect(runs(state) and invariant)\n    .then(timePasses).expect(not(runs(state))", "4.reps(_ => timePasses)).expect(not(runs(state))"),
    ],
    violates: ("onlyIdlenessTimesOut", "timePasses"),
    diverges: "theDeadlineCountsFromTheStartTest step 6 TimePasses.lower: expected {\"asked\":false,\"got\":0,\"receiver\":{\"tag\":\"GotFailure\",\"value\":{\"tag\":\"TimedOut\"}},\"sender\":{\"tag\":\"Cancelled\"}}, got {\"asked\":true,\"got\":0,\"receiver\":{\"tag\":\"Receiving\"},\"sender\":{\"tag\":\"Sending\"}}",
  },
  Mutant {
    name: "BugOnlyTheUpperDirectionCounts",
    run: "eitherDirectionPostponesTheTimeoutTest",
    edits: &[
      ("    idle: 0,\n    channels: s.channels", "    idle: if (d == Upper) 0 else s.idle,\n    channels: s.channels"),
      (".then(receiverAsks(Upper)).then(senderGives(Upper))\n    .then(2.reps(_ => timePasses)).then(receiverAsks(Lower)).then(senderGives(Lower))\n    .then(5.reps(_ => timePasses)).expect(runs(state) and invariant)\n    .then(timePasses).expect(DIRECTIONS.forall(d => state.channels.get(d).receiver == GotFailure(TimedOut)))\n    .expect(DIRECTIONS.forall(d => state.channels.get(d).sender == Cancelled) and invariant)", ""),
    ],
    violates: ("everyElementMovesTheDeadline", "senderGives"),
    diverges: "eitherDirectionPostponesTheTimeoutTest step 10 TimePasses.lower: expected {\"asked\":false,\"got\":1,\"receiver\":{\"tag\":\"GotFailure\",\"value\":{\"tag\":\"TimedOut\"}},\"sender\":{\"tag\":\"Cancelled\"}}, got {\"asked\":false,\"got\":1,\"receiver\":{\"tag\":\"Receiving\"},\"sender\":{\"tag\":\"Sending\"}}",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Direction {
  Upper,
  Lower,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Failure {
  TimedOut,
  SenderFailed,
}

impl Failure {
  fn of(error: &StreamError) -> Self {
    if let Some(timeout) = error.downcast_ref::<StreamTimeoutError>() {
      assert_eq!(timeout.kind(), StreamTimeoutKind::Idle);
      return Self::TimedOut;
    }
    assert_eq!(error.to_string(), FAILURE, "the spec has no such failure");
    Self::SenderFailed
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Completed,
  Failed,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotFailure(Failure),
  Left,
}

/// What the sender and the receiver of one direction see.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Channel {
  asked: bool,
  got: usize,
  sender: Sender,
  receiver: Receiver,
}

#[derive(Deserialize)]
struct ModelState {
  channels: BTreeMap<Direction, Channel>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(from = "ModelState")]
struct Seen {
  upper: Channel,
  lower: Channel,
}

impl From<ModelState> for Seen {
  fn from(ModelState { channels }: ModelState) -> Self {
    Self { upper: channels[&Direction::Upper], lower: channels[&Direction::Lower] }
  }
}

/// The sender and the receiver of one direction.
#[derive(Default)]
struct Ends {
  sender: PortUser,
  receiver: PortUser,
  /// How the test ended the sender.
  ended: Option<Sender>,
  given: u32,
}

impl Ends {
  fn connect(&self, builder: &mut GraphDsl, through: &FlowShape<u32, u32>) {
    let from = builder.add(self.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
    let to = builder.add(self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    builder.connect(from, through.inlet()).expect("the sender");
    builder.connect(through.outlet(), to).expect("the receiver");
  }

  fn seen(&self) -> Channel {
    let (sender, receiver) = (self.sender.sight(), self.receiver.sight());
    assert!(receiver.got == 0 || receiver.last == self.given, "the last element has arrived");
    Channel {
      asked: sender.asked && sender.output_end.is_none(),
      got: receiver.got,
      sender: match sender.output_end {
        | None => Sender::Sending,
        | Some("cancelled") => Sender::Cancelled,
        | Some(_) => self.ended.expect("the test ended the sender"),
      },
      receiver: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::GotCompletion,
        | Some("left") => Receiver::Left,
        | Some(_) => Receiver::GotFailure(Failure::of(receiver.failure.as_ref().expect("a failure"))),
      },
    }
  }

  fn end_sender(&mut self, end: Sender, act: Act) {
    self.ended = Some(end);
    self.sender.act(act);
  }
}

struct Bench {
  system: RestingSystem,
  upper: Ends,
  lower: Ends,
}

impl Bench {
  fn start(system: RestingSystem) -> Self {
    let (upper, lower) = (Ends::default(), Ends::default());
    let mut builder = GraphDsl::new();
    let (timeout, mat) = BidiFlow::<u32, u32, u32, u32, _>::bidirectional_idle_timeout(TIMEOUT)
      .add_to(&mut builder)
      .expect("the operator");
    upper.connect(&mut builder, timeout.top());
    lower.connect(&mut builder, timeout.bottom());
    RunnableGraph::from_graph(builder.build(mat).expect("a closed graph"))
      .run(&system.materializer)
      .expect("a running stream");
    let mut bench = Self { system, upper, lower };
    bench.system.rest();
    bench
  }

  const fn ends(&mut self, direction: Direction) -> &mut Ends {
    match direction {
      | Direction::Upper => &mut self.upper,
      | Direction::Lower => &mut self.lower,
    }
  }
}

struct Timed {
  threads: bool,
  bench: Option<Bench>,
}

impl Timed {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Timed {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system));
      return Ok(());
    }
    let bench = self.bench.as_mut().expect("Start comes first");
    if step.action_taken() == "TimePasses" {
      bench.system.advance(HALF_A_SECOND);
      return Ok(());
    }
    let ends = bench.ends(pick(step, "direction"));
    match step.action_taken() {
      | "ReceiverAsks" => ends.receiver.act(Act::Ask),
      | "SenderGives" => {
        ends.given += 1;
        ends.sender.act(Act::Give(ends.given));
      },
      | "SenderCompletes" => ends.end_sender(Sender::Completed, Act::Complete),
      | "SenderFails" => ends.end_sender(Sender::Failed, Act::Fail(StreamError::from_message(FAILURE))),
      | "ReceiverCancels" => ends.receiver.act(Act::CancelWithoutCause),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    bench.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let bench = self.bench.as_ref().expect("Start comes first");
    Ok(Seen { upper: bench.upper.seen(), lower: bench.lower.seen() })
  }
}

impl Driver for Timed {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Timed> for Seen {
  fn from_driver(driver: &Timed) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Timed {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn idle_timeout_bidi_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Timed::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn idle_timeout_bidi_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Timed::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn idle_timeout_bidi_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Timed::on_this_thread);
}
