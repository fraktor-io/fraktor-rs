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

//! Replays `specs/interface/interleave_all_contract.qnt` on `Source::interleave_all` and
//! `Flow::interleave_all` in a running graph, between senders and a receiver that do only what the spec says.

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFlow, GraphFragment},
  shape::{Inlet, Outlet},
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

const SPEC: &str = "specs/interface/interleave_all_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("aSegmentEndsATurnTest", 8),
  ("turnsGoRoundTest", 15),
  ("aFinishedInputGivesItsTurnOnTest", 6),
  ("theNextInputHasAWholeSegmentTest", 10),
  ("emptyOthersAreSkippedTest", 11),
  ("completesWithTheLastInputTest", 4),
  ("eagerCloseWithTheFirstTest", 5),
  ("eagerCloseWithAnotherTest", 11),
  ("eagerCloseWithoutATurnTest", 3),
  ("aLoneSourcePassesTest", 8),
  ("aLoneSourceIgnoresTheSegmentTest", 4),
  ("aZeroSegmentIsRefusedTest", 2),
  ("aFailureDropsTheElementsTest", 4),
  ("leavingCancelsTheInputsTest", 2),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTurnNeverEnds",
    run: "aSegmentEndsATurnTest",
    edits: &[("if (sent.count == s.segment) switched(sent) else sent", "sent")],
    violates: ("turnsAreKept", "senderGives"),
    diverges: "aSegmentEndsATurnTest step 7 Ask.got: expected 2, got 3",
  },
  Mutant {
    name: "BugTurnsGoBackwards",
    run: "aSegmentEndsATurnTest",
    edits: &[(
      "if (isOpen(lineOf(s, near))) near\n    else if (isOpen(lineOf(s, far))) far",
      "if (isOpen(lineOf(s, far))) far\n    else if (isOpen(lineOf(s, near))) near",
    )],
    violates: ("turnsAreKept", "ask"),
    diverges: r#"aSegmentEndsATurnTest step 7 Ask.last: expected {"tag":"FromThird"}, got {"tag":"FromSecond"}"#,
  },
  Mutant {
    name: "BugNextInputInheritsTheCount",
    run: "theNextInputHasAWholeSegmentTest",
    edits: &[
      ("{ ...s, count: 0, current:", "{ ...s, count: if (s.count == s.segment) 0 else s.count, current:"),
      // The sampler seldom finishes an input in the middle of a segment when other ends of the stream come first.
      ("nondet joined = Set(true, false)", "nondet joined = Set(true)"),
      ("Set(0, 1, 2)", "Set(2)"),
      ("nondet eager = Set(true, false)", "nondet eager = Set(false)"),
      ("any { ask, leave, senderActs, idle }", "any { ask, senderActs, idle }"),
      ("senderCompletes(input), senderFails(input) }", "senderCompletes(input) }"),
    ],
    violates: ("turnsAreKept", "ask"),
    diverges: "theNextInputHasAWholeSegmentTest step 7 Ask.got: expected 3, got 2",
  },
  Mutant {
    name: "BugFinishedInputKeepsItsTurn",
    run: "aFinishedInputGivesItsTurnOnTest",
    edits: &[("else if (input == s.current) switched(s)\n    else s", "else s")],
    violates: ("theCurrentInputIsOpen", "senderCompletes"),
    diverges: "aFinishedInputGivesItsTurnOnTest step 5 SenderCompletes.got: expected 1, got 2",
  },
  Mutant {
    name: "BugSwitchForgetsTheDemand",
    run: "aFinishedInputGivesItsTurnOnTest",
    edits: &[("val settled = served(closed)", "val settled = closed")],
    violates: ("aDemandIsServedAtOnce", "senderCompletes"),
    diverges: "aFinishedInputGivesItsTurnOnTest step 5 SenderCompletes.got: expected 1, got 2",
  },
  Mutant {
    name: "BugInputIsAskedInItsTurn",
    run: "completesWithTheLastInputTest",
    edits: &[("(s.joined or s.demand)", "s.demand")],
    violates: ("everyJoinedInputIsAskedAhead", "senderGives"),
    diverges: r#"completesWithTheLastInputTest step 1 SenderCompletes.second: expected {"asked":false,"sender":{"tag":"Sending"}}, got {"asked":true,"sender":{"tag":"Sending"}}"#,
  },
  Mutant {
    name: "BugLoneSourceIsAskedAhead",
    run: "aLoneSourcePassesTest",
    edits: &[(" and (s.joined or s.demand)", "")],
    violates: ("aLoneSourceIsAskedOnDemand", "senderGives"),
    diverges: r#"aLoneSourcePassesTest step 2 SenderGives.first: expected {"asked":true,"sender":{"tag":"Sending"}}, got {"asked":false,"sender":{"tag":"Sending"}}"#,
  },
  Mutant {
    name: "BugLoneSourceNeedsASegment",
    run: "aLoneSourceIgnoresTheSegmentTest",
    edits: &[
      ("bool = joined and segment == 0", "bool = segment == 0"),
      // The stream is refused then, and the run cannot go on.
      (".then(ask).then(senderGives(First)).expect(state.got == 1 and invariant)\n    .then(leave)", ""),
    ],
    violates: ("onlyAZeroSegmentIsRefused", "init"),
    diverges: r#"aLoneSourceIgnoresTheSegmentTest step 0 Begin.end: expected {"tag":"Refused"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugZeroSegmentIsTaken",
    run: "aZeroSegmentIsRefusedTest",
    edits: &[
      ("bool = joined and segment == 0", "bool = false"),
      // The stream runs then, and only an ended one is idle.
      (".expect(state.end == Refused and invariant).then(idle)", ""),
    ],
    violates: ("onlyAZeroSegmentIsRefused", "init"),
    diverges: r#"aZeroSegmentIsRefusedTest step 0 Begin.end: expected {"tag":"Receiving"}, got {"tag":"Refused"}"#,
  },
  Mutant {
    name: "BugEagerWaitsForEveryInput",
    run: "eagerCloseWithTheFirstTest",
    edits: &[("if (s.eager or allClosed(s))", "if (allClosed(s))")],
    violates: ("completesWithItsInputs", "senderCompletes"),
    diverges: r#"eagerCloseWithTheFirstTest step 4 Ask.end: expected {"tag":"Receiving"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugFirstCompletionEndsTheStream",
    run: "completesWithTheLastInputTest",
    edits: &[
      ("if (s.eager or allClosed(s))", "if (true)"),
      // The stream is over then, and the run cannot go on.
      (".then(senderCompletes(Third))\n    .expect(state.end == Receiving and state.second.asked and invariant)\n    .then(senderCompletes(Second))", ""),
    ],
    violates: ("completesWithItsInputs", "senderCompletes"),
    diverges: r#"completesWithTheLastInputTest step 1 SenderCompletes.end: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugFailureCompletesTheStream",
    run: "aFailureDropsTheElementsTest",
    edits: &[("end: Failed }", "end: Completed }")],
    violates: ("aFailureEndsTheStream", "senderFails"),
    diverges: r#"aFailureDropsTheElementsTest step 3 SenderFails.end: expected {"tag":"Completed"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugLeavingKeepsTheSenders",
    run: "leavingCancelsTheInputsTest",
    edits: &[("{ ...inputsCancelled(s), end: Left }", "{ ...s, end: Left }")],
    violates: ("anEndedStreamHasNoSender", "leave"),
    diverges: r#"leavingCancelsTheInputsTest step 1 Leave.first: expected {"asked":true,"sender":{"tag":"Sending"}}, got {"asked":false,"sender":{"tag":"Cancelled"}}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Input {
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
  Refused,
}

/// What a sender sees. The spec also knows whether a detacher holds its element.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Line {
  sender: Sender,
  asked: bool,
}

/// The part of the state of the spec that the senders and the receiver see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  got: usize,
  last: Giver,
  end: Receiver,
  first: Line,
  second: Line,
  third: Line,
}

/// A sender, which gives only elements that name its input.
#[derive(Default)]
struct Upstream {
  user: PortUser,
  /// The stream has this sender.
  present: bool,
  /// How the sender has ended by itself.
  end: Option<Sender>,
}

impl Upstream {
  fn source(&mut self) -> Source<u32> {
    self.present = true;
    Source::from_graph(GraphFragment::from_stage(self.user.clone().stage((0, 1), |stage| Outlet::new(stage, 0))))
  }

  fn sees(&self) -> Line {
    let sight = self.user.sight();
    let sender = match (self.end, sight.output_end) {
      | _ if !self.present => Sender::Absent,
      | (Some(end), _) => end,
      | (None, None) => Sender::Sending,
      | (None, Some(_)) => Sender::Cancelled,
    };
    Line { sender, asked: sender == Sender::Sending && sight.asked }
  }

  fn finish(&mut self, end: Sender, act: Act) {
    self.end = Some(end);
    self.user.act(act);
  }
}

/// The type whose method builds the stream.
#[derive(Clone, Copy)]
enum Front {
  Source,
  Flow,
}

struct Interleaved {
  system: RestingSystem,
  threads: bool,
  front: Front,
  upstreams: [Upstream; 3],
  receiver: PortUser,
  refused: bool,
}

impl Interleaved {
  fn new(front: Front, threads: bool) -> Self {
    let system = if threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
    Self { system, threads, front, upstreams: Default::default(), receiver: PortUser::default(), refused: false }
  }

  fn begin(&mut self, joined: bool, segment: usize, eager: bool) {
    let [first, second, third] = &mut self.upstreams;
    let source = first.source();
    let those = if joined { vec![second.source(), third.source()] } else { Vec::new() };
    let interleaved = match self.front {
      | Front::Source => source.interleave_all(those, segment, eager),
      | Front::Flow => {
        let flow: Flow<u32, u32, NotUsed> = Flow::from_graph(GraphFlow::identity());
        flow.interleave_all(those, segment, eager).map(|flow| source.via(flow))
      },
    };
    let Ok(interleaved) = interleaved else {
      self.refused = true;
      self.upstreams.iter_mut().for_each(|upstream| upstream.present = false);
      return;
    };
    let receiver = self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
    let sink = Sink::from_graph(GraphFragment::from_stage(receiver));
    interleaved.run_with(&sink, &self.system.materializer).expect("a running graph");
  }

  fn upstream(&mut self, step: &dyn StepView) -> &mut Upstream {
    &mut self.upstreams[pick::<Input>(step, "input") as usize]
  }

  fn seen(&self) -> Seen {
    let receiver = self.receiver.sight();
    let [first, second, third] = self.upstreams.each_ref().map(Upstream::sees);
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
        | _ if self.refused => Receiver::Refused,
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::Completed,
        | Some("failed") => Receiver::Failed,
        | Some(_) => Receiver::Left,
      },
      first,
      second,
      third,
    }
  }
}

impl ReplayDriver for Interleaved {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => self.begin(pick(step, "joined"), pick(step, "segment"), pick(step, "eager")),
      | "Ask" => self.receiver.act(Act::Ask),
      | "Leave" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => {
        let element = pick::<Input>(step, "input") as u32 + 1;
        self.upstream(step).user.act(Act::Give(element));
      },
      | "SenderCompletes" => self.upstream(step).finish(Sender::Finished, Act::Complete),
      | "SenderFails" => {
        let failure = Act::Fail(StreamError::from_message("the sender failed"));
        self.upstream(step).finish(Sender::Broke, failure);
      },
      // The stream is over: the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for Interleaved {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Interleaved> for Seen {
  fn from_driver(driver: &Interleaved) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Interleaved {
  /// A run on threads says nothing about threads if they have done nothing. A refused stream never runs.
  fn drop(&mut self) {
    if !self.refused {
      assert_eq!(self.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn interleave_all_of_a_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Interleaved::new(Front::Source, false));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn interleave_all_of_a_flow_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, || Interleaved::new(Front::Flow, true));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn interleave_all_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Interleaved::new(Front::Source, false));
}
