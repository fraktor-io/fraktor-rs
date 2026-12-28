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

//! Replays `specs/interface/graph_mat_value_contract.qnt` on `GraphDsl::materialized_value`,
//! `Flow::from_sink_and_source_mat` and `Source::maybe` in one running graph, between users that do
//! only what the spec says.

use std::sync::{Arc, Mutex};

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment},
  operators::basic_sources_sinks::MaybePromise,
  shape::{Inlet, Outlet},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  port_user::{Act, PortUser, PortUserStage},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/graph_mat_value_contract.qnt";

const SINK_VALUE: u32 = 1;
const SOURCE_VALUE: u32 = 2;
/// The element that the promise of `Source::maybe` is completed with.
const PROMISED: u32 = 5;

const RUNS: &[(&str, usize)] = &[
  ("anOutletEmitsTheValueTest", 2),
  ("allOutletsEmitTheValueTest", 3),
  ("leavingAnOutletLeavesTheOtherTest", 3),
  ("completionOfTheSinkLeavesTheSourceTest", 5),
  ("failureOfTheSinkLeavesTheSourceTest", 4),
  ("cancellationByTheSinkLeavesTheSourceTest", 4),
  ("completionOfTheSourceLeavesTheSinkTest", 5),
  ("failureOfTheSourceLeavesTheSinkTest", 4),
  ("cancellationOfTheSourceLeavesTheSinkTest", 4),
  ("cancellationBehindAKeptPromiseTest", 3),
  ("restsAfterEveryEndTest", 6),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugOutletEmitsNothing",
    run: "anOutletEmitsTheValueTest",
    edits: &[("firstGot: s.value, firstEnd: Completed", "firstEnd: Completed")],
    violates: ("anOutletCompletesWithTheValue", "firstAsks"),
    diverges: "anOutletEmitsTheValueTest step 1 FirstAsks.firstGot: expected 0, got 12",
  },
  Mutant {
    name: "BugOutletEmitsTheValueOfTheSource",
    run: "anOutletEmitsTheValueTest",
    edits: &[("firstGot: s.value, firstEnd: Completed", "firstGot: SOURCE_VALUE, firstEnd: Completed")],
    violates: ("anOutletCompletesWithTheValue", "firstAsks"),
    diverges: "anOutletEmitsTheValueTest step 1 FirstAsks.firstGot: expected 2, got 12",
  },
  Mutant {
    name: "BugOutletStaysOpen",
    run: "anOutletEmitsTheValueTest",
    edits: &[("firstGot: s.value, firstEnd: Completed", "firstGot: s.value")],
    violates: ("anOutletEmitsOnlyOnce", "firstAsks"),
    diverges: r#"anOutletEmitsTheValueTest step 1 FirstAsks.firstEnd: expected {"tag":"Receiving"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugLeavingAnOutletEndsTheOther",
    run: "leavingAnOutletLeavesTheOtherTest",
    edits: &[
      ("{ ...state, firstEnd: Left }", "{ ...state, firstEnd: Left, secondEnd: Completed }"),
      // The other outlet has ended too then, and the run cannot go on.
      (".then(firstLeaves).then(secondAsks)", ".then(firstLeaves)"),
    ],
    violates: ("anOutletCompletesWithTheValue", "firstLeaves"),
    diverges: r#"leavingAnOutletLeavesTheOtherTest step 1 FirstLeaves.secondEnd: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugFlowSwapsTheValues",
    run: "anOutletEmitsTheValueTest",
    edits: &[("combined(SINK_VALUE, SOURCE_VALUE)", "combined(SOURCE_VALUE, SINK_VALUE)")],
    violates: ("theFlowCombinesBothValues", "init"),
    diverges: "anOutletEmitsTheValueTest step 0 Run.value: expected 21, got 12",
  },
  Mutant {
    name: "BugFlowDropsTheValueOfTheSink",
    run: "anOutletEmitsTheValueTest",
    edits: &[("combined(SINK_VALUE, SOURCE_VALUE)", "SOURCE_VALUE")],
    violates: ("theFlowCombinesBothValues", "init"),
    diverges: "anOutletEmitsTheValueTest step 0 Run.value: expected 2, got 12",
  },
  Mutant {
    name: "BugCompletionOfTheSinkEndsTheSource",
    run: "completionOfTheSinkLeavesTheSourceTest",
    edits: &[
      ("sender: Finished, sinkEnd: Completed }", "sender: Finished, sinkEnd: Completed, receiverEnd: Completed }"),
      // The source has ended too then, and the run cannot go on.
      (
        "\n    .then(receiverAsks).then(promiseGives)\n    .expect(state.receiverGot == PROMISED and state.receiverEnd == Completed and invariant)",
        "",
      ),
    ],
    violates: ("theReceiverEndsWithThePromise", "senderCompletes"),
    diverges: r#"completionOfTheSinkLeavesTheSourceTest step 2 SenderCompletes.receiverEnd: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugFailureOfTheSinkFailsTheSource",
    run: "failureOfTheSinkLeavesTheSourceTest",
    edits: &[
      ("sender: Broke, sinkEnd: Failed }", "sender: Broke, sinkEnd: Failed, receiverEnd: Failed }"),
      // The source has ended too then, and the run cannot go on.
      (
        "\n    .then(promiseGives).then(receiverAsks)\n    .expect(state.receiverGot == PROMISED and state.receiverEnd == Completed and invariant)",
        "",
      ),
    ],
    violates: ("theReceiverEndsWithThePromise", "senderFails"),
    diverges: r#"failureOfTheSinkLeavesTheSourceTest step 1 SenderFails.receiverEnd: expected {"tag":"Failed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugCompletionOfTheSourceEndsTheSink",
    run: "completionOfTheSourceLeavesTheSinkTest",
    edits: &[("promise: Empty, receiverEnd: Completed }", "promise: Empty, receiverEnd: Completed, sinkEnd: Completed }")],
    violates: ("theSinkEndsWithItsSender", "promiseEndsEmpty"),
    diverges: r#"completionOfTheSourceLeavesTheSinkTest step 1 PromiseEndsEmpty.sinkEnd: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugCancellationOfTheSourceEndsTheSink",
    run: "cancellationOfTheSourceLeavesTheSinkTest",
    edits: &[("{ ...s, receiverEnd: Left,", "{ ...s, receiverEnd: Left, sinkEnd: Completed,")],
    violates: ("theSinkEndsWithItsSender", "receiverLeaves"),
    diverges: r#"cancellationOfTheSourceLeavesTheSinkTest step 1 ReceiverLeaves.sinkEnd: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugCancellationKeepsThePromiseOpen",
    run: "cancellationOfTheSourceLeavesTheSinkTest",
    edits: &[("if (s.promise == Unset) Empty else s.promise", "s.promise")],
    violates: ("aCancellationEndsThePromise", "receiverLeaves"),
    diverges: r#"cancellationOfTheSourceLeavesTheSinkTest step 1 ReceiverLeaves.promise: expected {"tag":"Unset"}, got {"tag":"Empty"}"#,
  },
  Mutant {
    name: "BugSourceForgetsAnEarlyElement",
    run: "failureOfTheSinkLeavesTheSourceTest",
    edits: &[("if (s.promise == Kept) emitted(s) else { ...s, receiverAsked: true }", "{ ...s, receiverAsked: true }")],
    violates: ("aKeptPromiseServesTheDemand", "receiverAsks"),
    diverges: r#"failureOfTheSinkLeavesTheSourceTest step 3 ReceiverAsks.receiverEnd: expected {"tag":"Receiving"}, got {"tag":"Completed"}"#,
  },
];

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
  Left,
  Completed,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Promise {
  Unset,
  Kept,
  Empty,
  Refused,
}

/// The state of the spec without `receiverAsked`, which only the source knows.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  value: u32,
  first_got: u32,
  first_end: Receiver,
  second_got: u32,
  second_end: Receiver,
  sender: Sender,
  sink_got: u32,
  sink_end: Receiver,
  promise: Promise,
  receiver_got: u32,
  receiver_end: Receiver,
}

fn receiving_stage(user: &PortUser) -> PortUserStage<Inlet<u32>> {
  user.clone().stage((1, 0), |stage| Inlet::new(stage, 0))
}

/// The last element that `user` has got, and how its input has ended.
fn received(user: &PortUser) -> (u32, Receiver) {
  let sight = user.sight();
  let end = match sight.input_end {
    | None => Receiver::Receiving,
    | Some("completed") => Receiver::Completed,
    | Some("failed") => Receiver::Failed,
    | Some(_) => Receiver::Left,
  };
  (sight.last, end)
}

struct Bench {
  system: RestingSystem,
  /// What `run` returned.
  value: u32,
  promise: MaybePromise<u32>,
  /// Behind the outlets of the materialized value.
  first: PortUser,
  second: PortUser,
  /// In front of the flow, inside its sink, and behind it.
  sender: PortUser,
  sink: PortUser,
  receiver: PortUser,
  /// How the sender has ended by itself.
  sender_end: Option<Sender>,
}

impl Bench {
  fn start(system: RestingSystem) -> Self {
    let [first, second, sender, sink, receiver] = [(); 5].map(|()| PortUser::default());
    let promise = Arc::new(Mutex::new(None));
    let materialized = promise.clone();
    let flow = Flow::from_sink_and_source_mat(
      Sink::from_graph(GraphFragment::from_stage(receiving_stage(&sink))).map_materialized_value(|_| SINK_VALUE),
      Source::maybe().map_materialized_value(move |promise: MaybePromise<u32>| {
        *materialized.lock().expect("promise") = Some(promise);
        SOURCE_VALUE
      }),
      |left, right| 10 * left + right,
    );
    let value = Self::graph(&flow, [&first, &second, &sender, &receiver])
      .expect("a closed graph")
      .run(&system.materializer)
      .expect("a running graph");
    let promise = promise.lock().expect("promise").take().expect("the source was materialized");
    let mut bench = Self { system, value, promise, first, second, sender, sink, receiver, sender_end: None };
    bench.settle();
    bench
  }

  fn graph(flow: &Flow<u32, u32, u32>, users: [&PortUser; 4]) -> Result<RunnableGraph<u32>, GraphWiringError> {
    let [first, second, sender, receiver] = users;
    let mut builder = GraphDsl::new();
    let (flow, value) = flow.graph().add_to(&mut builder)?;
    let (first_outlet, value) = builder.materialized_value(value)?;
    let (second_outlet, value) = builder.materialized_value(value)?;
    let sent = builder.add(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
    builder.connect(sent, flow.inlet())?;
    for (outlet, user) in [(flow.outlet(), receiver), (first_outlet, first), (second_outlet, second)] {
      let inlet = builder.add(receiving_stage(user));
      builder.connect(outlet, inlet)?;
    }
    Ok(RunnableGraph::from_graph(builder.build(value)?))
  }

  /// Waits until the graph rests. The sink always asks for more.
  fn settle(&mut self) {
    self.system.rest();
    self.sink.act(Act::AskAgain);
    self.system.rest();
  }

  fn end_sender(&mut self, end: Sender, act: Act) {
    self.sender_end = Some(end);
    self.sender.act(act);
  }

  fn apply(&mut self, action: &str) {
    let error = StreamError::from_message;
    match action {
      | "FirstAsks" => self.first.act(Act::Ask),
      | "FirstLeaves" => self.first.act(Act::CancelWithoutCause),
      | "SecondAsks" => self.second.act(Act::Ask),
      | "SecondLeaves" => self.second.act(Act::CancelWithoutCause),
      | "SenderGives" => {
        let next = self.sink.sight().last + 1;
        self.sender.act(Act::Give(next));
      },
      | "SenderCompletes" => self.end_sender(Sender::Finished, Act::Complete),
      | "SenderFails" => self.end_sender(Sender::Broke, Act::Fail(error("the sender failed"))),
      | "SinkLeaves" => self.sink.act(Act::CancelWithoutCause),
      | "ReceiverAsks" => self.receiver.act(Act::Ask),
      | "ReceiverLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "PromiseGives" => assert!(self.promise.try_success(Some(PROMISED)), "the promise is unset"),
      | "PromiseEndsEmpty" => assert!(self.promise.try_success(None), "the promise is unset"),
      | "PromiseFails" => assert!(self.promise.try_failure(error("the promise failed")), "the promise is unset"),
      // Every receiver has ended: nobody acts, and the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.settle();
  }

  fn seen(&self) -> Seen {
    let (first_got, first_end) = received(&self.first);
    let (second_got, second_end) = received(&self.second);
    let (sink_got, sink_end) = received(&self.sink);
    let (receiver_got, receiver_end) = received(&self.receiver);
    Seen {
      value: self.value,
      first_got,
      first_end,
      second_got,
      second_end,
      sender: match (self.sender_end, self.sender.sight().output_end) {
        | (Some(end), _) => end,
        | (None, None) => Sender::Sending,
        | (None, Some(_)) => Sender::Cancelled,
      },
      sink_got,
      sink_end,
      promise: if self.promise.is_some() {
        Promise::Kept
      } else if self.promise.is_none() {
        Promise::Empty
      } else if self.promise.is_completed() {
        Promise::Refused
      } else {
        Promise::Unset
      },
      receiver_got,
      receiver_end,
    }
  }
}

struct Materialized {
  threads: bool,
  bench: Bench,
}

impl Materialized {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: Bench::start(RestingSystem::on_this_thread()) }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::start(RestingSystem::on_threads()) }
  }
}

impl ReplayDriver for Materialized {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    // The bench is new for each run, so the first step finds it as `Run` leaves it.
    if step.action_taken() != "Run" {
      self.bench.apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.seen())
  }
}

impl Driver for Materialized {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Materialized> for Seen {
  fn from_driver(driver: &Materialized) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Materialized {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_mat_value_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Materialized::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_mat_value_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Materialized::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_mat_value_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Materialized::on_this_thread);
}
