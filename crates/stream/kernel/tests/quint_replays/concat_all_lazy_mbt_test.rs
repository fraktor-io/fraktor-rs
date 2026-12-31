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

//! Replays `specs/interface/concat_all_lazy_contract.qnt` on `concat_all_lazy` of a source, of a flow and of
//! an outlet in a running graph, between up to three senders and a receiver that do only what the spec says.

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment},
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
  traversal::{Keep, NotUsed},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/concat_all_lazy_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("allSourcesInOrderTest", 11),
  ("aWaitingDemandGoesToTheNextTest", 5),
  ("aFinishedSourceIsSkippedTest", 5),
  ("finishedLaterSourcesEndWithTheFirstTest", 5),
  ("oneLaterSourceTest", 5),
  ("noLaterSourceTest", 5),
  ("aSingleElementWaitsForADemandTest", 5),
  ("aWaitingDemandTakesTheSingleElementTest", 3),
  ("anIterableCompletesWithItsLastElementTest", 5),
  ("aWaitingDemandTakesOneOfTheIterableTest", 4),
  ("stopFailsTheStreamAtABrokenElementTest", 4),
  ("resumeLeavesABrokenElementOutTest", 4),
  ("restartBeginsAgainAtABrokenElementTest", 6),
  ("aKnownFailureDoesNotWaitTest", 2),
  ("aFailureOfTheFirstKeepsTheElementsBackTest", 3),
  ("anEmptyLaterSourceTest", 3),
  ("leavingCancelsTheLaterSourcesTest", 4),
  ("aFailureCancelsTheLaterSourcesTest", 3),
  ("aLaterFailureEndsTheStreamAtOnceTest", 2),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugLaterSourcesAreAskedAtOnce",
    run: "allSourcesInOrderTest",
    edits: &[(
      "secondAsked: s.demand and s.active == Second,",
      "secondAsked: (s.demand or s.active == First) and s.secondSender == Sending,",
    )],
    violates: ("onlyTheActiveIsAsked", "senderCompletes"),
    diverges: "allSourcesInOrderTest step 1 Ask.secondAsked: expected true, got false",
  },
  Mutant {
    name: "BugTheTurnSkipsTheSecond",
    run: "aWaitingDemandGoesToTheNextTest",
    edits: &[(
      "(s.secondSender == Sending or s.kept > 0)",
      "((s.secondSender == Sending and s.thirdSender != Sending) or s.kept > 0)",
    )],
    violates: ("theOrderIsKept", "senderCompletes"),
    diverges: "aWaitingDemandGoesToTheNextTest step 2 SenderCompletes.secondAsked: expected false, got true",
  },
  Mutant {
    name: "BugAWaitingDemandIsLost",
    run: "aWaitingDemandGoesToTheNextTest",
    edits: &[
      (
        "val settled = finished(s, port)\n    rested(settled)",
        "val settled = finished(s, port)\n    { ...settled, firstAsked: settled.firstAsked and settled.active == \
         First }",
      ),
      ("\n    .then(senderGivesTheLast(Third)).expect(state.end == Completed and state.got == 1 and invariant)", ""),
    ],
    violates: ("aDemandReachesTheActive", "senderCompletes"),
    diverges: "aWaitingDemandGoesToTheNextTest step 2 SenderCompletes.secondAsked: expected false, got true",
  },
  Mutant {
    name: "BugAFinishedSourceGetsATurn",
    run: "aFinishedSourceIsSkippedTest",
    edits: &[
      ("s.active == First and (s.secondSender == Sending", "s.active == First and (s.secondSender != Absent"),
      (
        "\n    .then(senderGivesTheLast(Third)).expect(state.last == FromThird and state.end == Completed and \
         invariant)",
        "",
      ),
    ],
    violates: ("theActiveStillSends", "senderCompletes"),
    diverges: "aFinishedSourceIsSkippedTest step 3 SenderCompletes.secondAsked: expected true, got false",
  },
  Mutant {
    name: "BugTheFirstCompletionEndsTheStream",
    run: "oneLaterSourceTest",
    edits: &[
      (
        "if (port == s.active) turnPassed(closed) else closed",
        "if (port == s.active) ended(closed, Completed) else closed",
      ),
      (
        "\n    .then(ask).then(senderGivesTheLast(Second)).expect(state.end == Completed and state.last == \
         FromSecond and invariant)",
        "",
      ),
    ],
    violates: ("completesWithTheLast", "senderCompletes"),
    diverges: r#"oneLaterSourceTest step 2 SenderGivesTheLast.end: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugAFailureCompletesTheStream",
    run: "aFailureCancelsTheLaterSourcesTest",
    edits: &[("ended(broken, Failed)", "ended(broken, Completed)")],
    violates: ("aFailureEndsTheStream", "senderFails"),
    diverges: r#"aFailureCancelsTheLaterSourcesTest step 2 SenderFails.end: expected {"tag":"Completed"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugALaterFailureWaitsForItsTurn",
    run: "aLaterFailureEndsTheStreamAtOnceTest",
    edits: &[(
      "val settled = ended(broken, Failed)",
      "val settled = if (port == s.active) ended(broken, Failed) else broken",
    )],
    violates: ("aFailureEndsTheStream", "senderFails"),
    diverges: r#"aLaterFailureEndsTheStreamAtOnceTest step 1 SenderFails.end: expected {"tag":"Receiving"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugLeavingKeepsTheLaterSources",
    run: "leavingCancelsTheLaterSourcesTest",
    edits: &[(
      "val settled = ended(s, Left)",
      "val settled = { ...s, firstSender: dismissed(s.firstSender), demand: false, end: Left }",
    )],
    violates: ("anEndedStreamHasNoSender", "leave"),
    diverges: r#"leavingCancelsTheLaterSourcesTest step 3 Leave.secondSender: expected {"tag":"Sending"}, got {"tag":"Cancelled"}"#,
  },
  Mutant {
    name: "BugLaterSourcesDoNotStart",
    run: "leavingCancelsTheLaterSourcesTest",
    edits: &[("thirdSender: if (later == Two) Sending", "thirdSender: if (later == Two) Cancelled")],
    violates: ("everySourceRunsFromTheStart", "init"),
    diverges: r#"leavingCancelsTheLaterSourcesTest step 0 Begin.thirdSender: expected {"tag":"Cancelled"}, got {"tag":"Sending"}"#,
  },
  Mutant {
    name: "BugAKnownFailureWaitsForTheFirst",
    run: "aKnownFailureDoesNotWaitTest",
    edits: &[
      ("if (fresh.broken) ended(fresh, Failed) else fresh", "fresh"),
      ("state.firstSender == Cancelled and invariant)\n    .then(idle)", "invariant)"),
    ],
    violates: ("aFailureEndsTheStream", "init"),
    diverges: r#"aKnownFailureDoesNotWaitTest step 0 Begin.end: expected {"tag":"Receiving"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugAKeptElementOvertakesTheFirst",
    run: "aFailureOfTheFirstKeepsTheElementsBackTest",
    edits: &[("not(s.demand) or s.active != Second or s.kept == 0", "not(s.demand) or s.kept == 0")],
    violates: ("theOrderIsKept", "ask"),
    diverges: "aFailureOfTheFirstKeepsTheElementsBackTest step 1 Ask.firstAsked: expected false, got true",
  },
  Mutant {
    name: "BugAnIterableCompletesOneDemandLate",
    run: "anIterableCompletesWithItsLastElementTest",
    edits: &[("if (sent.kept == 0) ended(sent, Completed) else sent", "sent")],
    violates: ("theActiveStillSends", "ask"),
    diverges: r#"anIterableCompletesWithItsLastElementTest step 4 Ask.end: expected {"tag":"Receiving"}, got {"tag":"Completed"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Later {
  Nothing,
  OnlyEmpty,
  OnlySingle,
  OnlyIterable,
  OnlyFailed,
  BreakingStop,
  BreakingResume,
  BreakingRestart,
  One,
  Two,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Port {
  First,
  Second,
  Third,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Giver {
  Nowhere,
  FromFirst,
  FromSecond,
  FromThird,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Absent,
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
  Failed,
  Left,
}

/// The part of the state of the spec that the senders and the receiver see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  got: usize,
  last: Giver,
  end: Receiver,
  first_sender: Sender,
  second_sender: Sender,
  third_sender: Sender,
  first_asked: bool,
  second_asked: bool,
  third_asked: bool,
}

/// The number of the source that an element comes from. The element 0 breaks when the stream makes its copy.
#[derive(Debug)]
struct Element(u32);

impl Clone for Element {
  fn clone(&self) -> Self {
    assert_ne!(self.0, 0, "a broken element");
    Self(self.0)
  }
}

/// Three elements of the second source, the second of which breaks.
fn breaking(decider: SupervisionDecider) -> Source<Element> {
  Source::from_vec(vec![Element(2), Element(0), Element(2)]).with_attributes(Attributes::supervision_strategy(decider))
}

/// A sender, which gives only elements that name its place.
#[derive(Default)]
struct Upstream {
  user: PortUser,
  present: bool,
  /// How the sender has ended by itself.
  end: Option<Sender>,
}

impl Upstream {
  fn source(&mut self) -> Source<Element> {
    self.present = true;
    let stage = self.user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    Source::from_graph(GraphFragment::from_stage(stage)).via(Flow::from_function(Element))
  }

  fn sees(&self) -> (Sender, bool) {
    if !self.present {
      return (Sender::Absent, false);
    }
    let sight = self.user.sight();
    let sender = match (self.end, sight.output_end) {
      | (Some(end), _) => end,
      | (None, None) => Sender::Sending,
      | (None, Some(_)) => Sender::Cancelled,
    };
    (sender, sender == Sender::Sending && sight.asked)
  }

  fn finish(&mut self, end: Sender, act: Act) {
    self.end = Some(end);
    self.user.act(act);
  }
}

/// Where `concat_all_lazy` is called.
#[derive(Clone, Copy)]
enum Caller {
  Source,
  Flow,
  Outlet,
}

struct Bench {
  system: RestingSystem,
  caller: Caller,
  upstreams: [Upstream; 3],
  receiver: PortUser,
}

impl Bench {
  fn new(system: RestingSystem, caller: Caller) -> Self {
    Self { system, caller, upstreams: Default::default(), receiver: PortUser::default() }
  }

  fn graph(&mut self, later: Later) -> Result<RunnableGraph<NotUsed>, GraphWiringError> {
    let [first, second, third] = &mut self.upstreams;
    let source = first.source();
    let those = match later {
      | Later::Nothing => Vec::new(),
      | Later::OnlyEmpty => vec![Source::empty()],
      | Later::OnlySingle => vec![Source::single(Element(2))],
      | Later::OnlyIterable => vec![Source::from_vec(vec![Element(2), Element(2)])],
      | Later::OnlyFailed => vec![Source::failed(StreamError::from_message("a known failure"))],
      | Later::BreakingStop => vec![breaking(SupervisionDecider::stopping())],
      | Later::BreakingResume => vec![breaking(SupervisionDecider::resuming())],
      | Later::BreakingRestart => vec![breaking(SupervisionDecider::restarting())],
      | Later::One => vec![second.source()],
      | Later::Two => vec![second.source(), third.source()],
    };
    let received = self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
    let sink = Flow::from_function(|Element(place)| place)
      .to_mat(Sink::from_graph(GraphFragment::from_stage(received)), Keep::left);
    match self.caller {
      | Caller::Source => Ok(source.concat_all_lazy(those).to(sink)),
      | Caller::Flow => {
        let same = Flow::from_function(|element: Element| element);
        Ok(source.via(same.concat_all_lazy(those)).to(sink))
      },
      | Caller::Outlet => {
        let mut builder = GraphDsl::new();
        let (outlet, mat) = source.graph().add_to(&mut builder)?;
        let (inlet, unused) = sink.graph().add_to(&mut builder)?;
        builder.discard(unused)?;
        builder.from(outlet).concat_all_lazy(those)?.to(inlet)?;
        Ok(RunnableGraph::from_graph(builder.build(mat)?))
      },
    }
  }

  fn upstream(&mut self, port: Port) -> &mut Upstream {
    &mut self.upstreams[port as usize]
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Begin" => {
        let graph = self.graph(pick(step, "later")).expect("a closed graph");
        graph.run(&self.system.materializer).expect("a running graph");
      },
      | "Ask" => self.receiver.act(Act::Ask),
      | "Leave" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => {
        let port = pick(step, "port");
        self.upstream(port).user.act(Act::Give(port as u32 + 1));
      },
      | "SenderGivesTheLast" => {
        let port = pick(step, "port");
        let last = Act::All(vec![Act::Give(port as u32 + 1), Act::Complete]);
        self.upstream(port).finish(Sender::Finished, last);
      },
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
    let [(first_sender, first_asked), (second_sender, second_asked), (third_sender, third_asked)] =
      self.upstreams.each_ref().map(Upstream::sees);
    Seen {
      got: receiver.got,
      last: match receiver.last {
        | 0 => Giver::Nowhere,
        | 1 => Giver::FromFirst,
        | 2 => Giver::FromSecond,
        | 3 => Giver::FromThird,
        | other => panic!("no sender gives {other}"),
      },
      end: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::Completed,
        | Some("failed") => Receiver::Failed,
        | Some(_) => Receiver::Left,
      },
      first_sender,
      second_sender,
      third_sender,
      first_asked,
      second_asked,
      third_asked,
    }
  }
}

struct Concatenated {
  threads: bool,
  bench: Bench,
}

impl Concatenated {
  fn on_this_thread(caller: Caller) -> Self {
    Self { threads: false, bench: Bench::new(RestingSystem::on_this_thread(), caller) }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::new(RestingSystem::on_threads(), Caller::Source) }
  }
}

impl ReplayDriver for Concatenated {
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

impl Driver for Concatenated {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Concatenated> for Seen {
  fn from_driver(driver: &Concatenated) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Concatenated {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn concat_all_lazy_replays_the_runs() {
  for caller in [Caller::Source, Caller::Flow, Caller::Outlet] {
    replay_mbt(SPEC, RUNS, || Concatenated::on_this_thread(caller));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn concat_all_lazy_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Concatenated::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn concat_all_lazy_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Concatenated::on_this_thread(Caller::Source));
}
