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

//! Replays `specs/interface/zip_with_contract.qnt` on `ZipWith` in a running graph, between two senders and a
//! receiver that do only what the spec says.

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{zip_unzip::tuple_junction::ZipWith, GraphDsl},
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/zip_with_contract.qnt";

/// What a sender adds to the number of an element for which the function fails.
const FAULT: u32 = 1000;

const FUNCTION_FAILED: &str = "the function failed";

const RUNS: &[(&str, usize)] = &[
  ("happyCaseTest", 9),
  ("sadCaseTest", 7),
  ("aPullServesAWaitingPairTest", 4),
  ("aPullCanFailTheStageTest", 4),
  ("resumeDropsThePairTest", 6),
  ("restartDropsThePairTest", 6),
  ("aDroppedLastPairCompletesTest", 5),
  ("anEmptyLeftInputCompletesTest", 3),
  ("anEmptyRightInputCompletesTest", 4),
  ("aWaitingElementOutlivesItsSenderTest", 3),
  ("theLastPairGoesOutBeforeTheEndTest", 5),
  ("aFailedLeftInputTest", 3),
  ("aFailedRightInputTest", 4),
  ("leavingCancelsTheInputsTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugDroppedPairTakesTheDemand",
    run: "resumeDropsThePairTest",
    edits: &[("{ ...taken(s), dropped: s.dropped + 1 }", "{ ...taken(s), demand: false, dropped: s.dropped + 1 }")],
    violates: ("everyDemandGetsOneElement", "senderGives"),
    diverges: "resumeDropsThePairTest step 5 SenderGives.got: expected 0, got 1",
  },
  Mutant {
    name: "BugRestartStops",
    run: "aDroppedLastPairCompletesTest",
    edits: &[("else if (s.directive == Stop)", "else if (s.directive != Resume)")],
    violates: ("theDeciderIsObeyed", "senderGives"),
    diverges: r#"aDroppedLastPairCompletesTest step 4 Ask.end: expected {"tag":"FunctionFailed"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugCompletionTakesOneMorePull",
    run: "theLastPairGoesOutBeforeTheEndTest",
    edits: &[("if (s.willShutDown) ended(s, Completed) else s", "s")],
    violates: ("completesWithAnExhaustedInput", "senderGives"),
    diverges: r#"theLastPairGoesOutBeforeTheEndTest step 4 Ask.end: expected {"tag":"Receiving"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugCompletionDropsTheLastElement",
    run: "aWaitingElementOutlivesItsSenderTest",
    edits: &[("if (input == Empty) ended(s, Completed) else { ...s, willShutDown: true }", "ended(s, Completed)")],
    violates: ("completesBehindItsPairs", "senderCompletes"),
    diverges: r#"aWaitingElementOutlivesItsSenderTest step 2 SenderCompletes.end: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugTheRightElementStays",
    run: "aPullServesAWaitingPairTest",
    edits: &[("State = { ...s, left: Empty, right: Empty }", "State = { ...s, left: Empty }")],
    violates: ("pairsStayAligned", "senderGives"),
    diverges: "aPullServesAWaitingPairTest step 3 Ask.rightAsked: expected false, got true",
  },
  Mutant {
    name: "BugAFullPairWaitsForTheNextElement",
    run: "aPullServesAWaitingPairTest",
    edits: &[("val settled = pushed(pulled)", "val settled = pulled")],
    violates: ("aFullPairIsServedAtOnce", "ask"),
    diverges: "aPullServesAWaitingPairTest step 3 Ask.got: expected 0, got 1",
  },
  Mutant {
    name: "BugWaitingInputIsAsked",
    run: "happyCaseTest",
    edits: &[("leftAsked: s.leftSender == Sending and s.left == Empty,", "leftAsked: s.leftSender == Sending,")],
    violates: ("aWaitingInputIsNotAsked", "senderGives"),
    diverges: "happyCaseTest step 2 SenderGives.leftAsked: expected true, got false",
  },
  Mutant {
    name: "BugFailureCompletesTheStream",
    run: "aFailedLeftInputTest",
    edits: &[("ended(broken, SenderFailed)", "ended(broken, Completed)")],
    violates: ("aFailureEndsTheStream", "senderFails"),
    diverges: r#"aFailedLeftInputTest step 2 SenderFails.end: expected {"tag":"Completed"}, got {"tag":"SenderFailed"}"#,
  },
  Mutant {
    name: "BugLeavingKeepsTheSenders",
    run: "leavingCancelsTheInputsTest",
    edits: &[("if (sender == Sending) Cancelled else sender", "sender")],
    violates: ("anEndedStageHasNoSender", "senderCompletes"),
    diverges: "leavingCancelsTheInputsTest step 2 Leave.leftAsked: expected true, got false",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Port {
  LeftIn,
  RightIn,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Directive {
  Stop,
  Resume,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Finished,
  Broke,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  Completed,
  SenderFailed,
  FunctionFailed,
  Left,
}

/// The part of the state of the spec that the senders and the receiver see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  got: usize,
  last_left: u32,
  last_right: u32,
  end: Receiver,
  left_sender: Sender,
  right_sender: Sender,
  left_asked: bool,
  right_asked: bool,
}

/// A sender, which numbers its elements from 1.
#[derive(Default)]
struct Upstream {
  user: PortUser,
  given: u32,
  /// How the sender has ended by itself.
  end: Option<Sender>,
}

impl Upstream {
  fn sees(&self) -> (Sender, bool) {
    let sight = self.user.sight();
    let sender = match (self.end, sight.output_end) {
      | (Some(end), _) => end,
      | (None, None) => Sender::Sending,
      | (None, Some(_)) => Sender::Cancelled,
    };
    (sender, sender == Sender::Sending && sight.asked)
  }

  fn give(&mut self, faulty: bool) {
    self.given += 1;
    self.user.act(Act::Give(if faulty { FAULT + self.given } else { self.given }));
  }

  fn finish(&mut self, end: Sender, act: Act) {
    self.end = Some(end);
    self.user.act(act);
  }
}

/// How the function fails.
#[derive(Clone, Copy)]
enum Failure {
  Returned,
  Panicked,
}

/// Writes both numbers into one, or returns `None` for a faulty element.
fn zipped((left, right): (u32, u32)) -> Option<u32> {
  (left < FAULT && right < FAULT).then_some(left * 100 + right)
}

impl Failure {
  fn zip(self) -> ZipWith<(u32, u32), u32> {
    match self {
      | Self::Returned => {
        ZipWith::try_new(|pair| zipped(pair).ok_or_else(|| StreamError::from_message(FUNCTION_FAILED)))
      },
      | Self::Panicked => ZipWith::new(|pair| zipped(pair).expect(FUNCTION_FAILED)),
    }
  }
}

struct Bench {
  system: RestingSystem,
  failure: Failure,
  left: Upstream,
  right: Upstream,
  receiver: PortUser,
}

impl Bench {
  fn new(system: RestingSystem, failure: Failure) -> Self {
    Self { system, failure, left: Upstream::default(), right: Upstream::default(), receiver: PortUser::default() }
  }

  fn graph(&self, directive: Directive) -> Result<RunnableGraph<NotUsed>, GraphWiringError> {
    let decider = match directive {
      | Directive::Stop => SupervisionDecider::stopping(),
      | Directive::Resume => SupervisionDecider::resuming(),
      | Directive::Restart => SupervisionDecider::restarting(),
    };
    let mut builder = GraphDsl::new();
    let zip = builder.add(self.failure.zip());
    let (left, right) = zip.inlets();
    for (upstream, inlet) in [(&self.left, left), (&self.right, right)] {
      let sent = builder.add(upstream.user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
      builder.connect(sent, inlet)?;
    }
    let received = builder.add(self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    builder.connect(zip.out(), received)?;
    let mat = builder.not_used();
    let graph = RunnableGraph::from_graph(builder.build(mat)?);
    Ok(graph.with_attributes(Attributes::supervision_strategy(decider)))
  }

  fn upstream(&mut self, port: Port) -> &mut Upstream {
    match port {
      | Port::LeftIn => &mut self.left,
      | Port::RightIn => &mut self.right,
    }
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Begin" => {
        let graph = self.graph(pick(step, "directive")).expect("a closed graph");
        graph.run(&self.system.materializer).expect("a running graph");
      },
      | "Ask" => self.receiver.act(Act::Ask),
      | "Leave" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => self.upstream(pick(step, "port")).give(pick(step, "faulty")),
      | "SenderCompletes" => self.upstream(pick(step, "port")).finish(Sender::Finished, Act::Complete),
      | "SenderFails" => {
        let failure = Act::Fail(StreamError::from_message("the sender failed"));
        self.upstream(pick(step, "port")).finish(Sender::Broke, failure);
      },
      // The stream is over: the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn seen(&self) -> Seen {
    let receiver = self.receiver.sight();
    let (left_sender, left_asked) = self.left.sees();
    let (right_sender, right_asked) = self.right.sees();
    Seen {
      got: receiver.got,
      last_left: receiver.last / 100,
      last_right: receiver.last % 100,
      end: match (receiver.input_end, &receiver.failure) {
        | (None, _) => Receiver::Receiving,
        | (Some("completed"), _) => Receiver::Completed,
        | (_, Some(error)) if error.to_string().contains(FUNCTION_FAILED) => Receiver::FunctionFailed,
        | (_, Some(_)) => Receiver::SenderFailed,
        | (Some(_), None) => Receiver::Left,
      },
      left_sender,
      right_sender,
      left_asked,
      right_asked,
    }
  }
}

struct Zipped {
  threads: bool,
  bench: Bench,
}

impl Zipped {
  /// The function returns its failures.
  fn on_this_thread() -> Self {
    Self { threads: false, bench: Bench::new(RestingSystem::on_this_thread(), Failure::Returned) }
  }

  /// The function panics.
  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::new(RestingSystem::on_threads(), Failure::Panicked) }
  }
}

impl ReplayDriver for Zipped {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.bench.apply(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.seen())
  }
}

impl Driver for Zipped {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Zipped> for Seen {
  fn from_driver(driver: &Zipped) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Zipped {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_with_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Zipped::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_with_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Zipped::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn zip_with_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Zipped::on_this_thread);
}
