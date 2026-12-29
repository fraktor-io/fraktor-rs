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

//! Replays `specs/interface/merge_preferred_contract.qnt` on `MergePreferred` in a running graph, between
//! three senders and a receiver that do only what the spec says.

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{junction::MergePreferred, GraphDsl},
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

const SPEC: &str = "specs/interface/merge_preferred_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("preferredGoesFirstTest", 11),
  ("anEarlierSecondaryStaysFirstTest", 9),
  ("aWaitingDemandIsServedAtOnceTest", 7),
  ("completesWithTheLastInputTest", 7),
  ("emptyInputsCompleteAtOnceTest", 4),
  ("eagerCompletionTakesNoMoreTest", 7),
  ("eagerPreferredCompletesTest", 3),
  ("onlyOneSecondaryIsLateTest", 9),
  ("aBlockedPreferredIsLateTest", 10),
  ("aFailureDropsTheQueueTest", 4),
  ("aFailureOfThePreferredTest", 3),
  ("leavingCancelsTheInputsTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugThirdPreferredIsTaken",
    run: "preferredGoesFirstTest",
    edits: &[(
      "if (s.preferredEmitting == MAX_EMITTING) { ...s, preferredBlocked: true }\n    else if (s.demand)",
      "if (s.demand)",
    )],
    violates: ("atMostTwoPreferredWait", "senderGives"),
    diverges: "preferredGoesFirstTest step 5 SenderGives.preferredAsked: expected true, got false",
  },
  Mutant {
    name: "BugSecondaryPassesThePreferred",
    run: "preferredGoesFirstTest",
    edits: &[("if (s.preferredEmitting > 0) { ...s, firstBlocked: true }\n    else if (s.demand)", "if (s.demand)")],
    violates: ("noSecondaryPassesAPreferred", "senderGives"),
    diverges: r#"preferredGoesFirstTest step 6 Ask.firstAsked: expected true, got false"#,
  },
  Mutant {
    name: "BugBlockedPreferredIsForgotten",
    run: "preferredGoesFirstTest",
    edits: &[("if (s.preferredBlocked) preferredQueued(s)\n    else if", "if")],
    violates: ("onlyThePreferredBlocks", "ask"),
    diverges: "preferredGoesFirstTest step 6 Ask.preferredAsked: expected false, got true",
  },
  Mutant {
    name: "BugEveryLateSecondaryIsKept",
    run: "onlyOneSecondaryIsLateTest",
    edits: &[
      ("bool = s.completionWaits\n", "bool = false\n"),
      // The sampler needs seven steps that no end of the stream cuts short.
      ("Set(true, false).oneOf()", "Set(false).oneOf()"),
      ("any { ask, leave, senderActs, idle }", "any { ask, senderActs, idle }"),
      ("senderCompletes(port), senderFails(port) }", "senderCompletes(port) }"),
    ],
    violates: ("atMostOneSecondaryIsLate", "ask"),
    diverges: r#"onlyOneSecondaryIsLateTest step 8 Ask.end: expected {"tag":"Receiving"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugCompletionPassesTheElements",
    run: "completesWithTheLastInputTest",
    edits: &[
      ("if (s.completionWaits and nothingWaits(s))", "if (s.completionWaits)"),
      // The stream is over then, and nobody can ask.
      ("\n    .then(ask).expect(state.last == FromFirst and state.end == Completed and invariant)", ""),
    ],
    violates: ("completesBehindItsElements", "senderCompletes"),
    diverges: r#"completesWithTheLastInputTest step 4 SenderCompletes.end: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugEagerWaitsForEveryInput",
    run: "eagerCompletionTakesNoMoreTest",
    edits: &[("if (s.eager or allFinished(s))", "if (allFinished(s))")],
    violates: ("completesWithItsInputs", "senderCompletes"),
    diverges: r#"eagerCompletionTakesNoMoreTest step 4 SenderCompletes.firstSender: expected {"tag":"Sending"}, got {"tag":"Cancelled"}"#,
  },
  Mutant {
    name: "BugFirstCompletionEndsTheStage",
    run: "completesWithTheLastInputTest",
    edits: &[
      ("if (s.eager or allFinished(s))", "if (s.eager or s.preferredSender == Finished)"),
      // The stream is over then, and the run cannot go on.
      (".then(senderGives(First)).then(senderCompletes(First))\n", "\n"),
      (".then(senderCompletes(Second)).expect(state.completionWaits and invariant)\n    .then(ask)", ""),
    ],
    violates: ("completesWithItsInputs", "senderCompletes"),
    diverges: r#"completesWithTheLastInputTest step 1 SenderCompletes.end: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugFailureCompletesTheStream",
    run: "aFailureDropsTheQueueTest",
    edits: &[("end: Failed }", "end: Completed }")],
    violates: ("aFailureEndsTheStream", "senderFails"),
    diverges: r#"aFailureDropsTheQueueTest step 3 SenderFails.end: expected {"tag":"Completed"}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugLeavingKeepsTheSenders",
    run: "leavingCancelsTheInputsTest",
    edits: &[("{ ...emptied(inputsCancelled(s)), end: Left }", "{ ...emptied(s), end: Left }")],
    violates: ("anEndedStageHasNoSender", "leave"),
    diverges: r#"leavingCancelsTheInputsTest step 3 Leave.preferredAsked: expected true, got false"#,
  },
  Mutant {
    name: "BugWaitingSecondaryIsAsked",
    run: "anEarlierSecondaryStaysFirstTest",
    edits: &[(" and not(firstWaits(s)),", ",")],
    violates: ("aWaitingInputIsNotAsked", "senderGives"),
    diverges: "anEarlierSecondaryStaysFirstTest step 2 SenderGives.firstAsked: expected true, got false",
  },
  Mutant {
    name: "BugCancelledInputKeepsItsElement",
    run: "eagerCompletionTakesNoMoreTest",
    edits: &[
      ("s.firstBlocked and s.firstSender == Finished", "s.firstBlocked"),
      // The sampler seldom gets there in an eager stage when other ends of the stream come first.
      ("Set(true, false).oneOf()", "Set(true).oneOf()"),
      ("any { ask, leave, senderActs, idle }", "any { ask, senderActs, idle }"),
      ("senderCompletes(port), senderFails(port) }", "senderCompletes(port) }"),
    ],
    violates: ("aCancelledInputHasNoElement", "senderCompletes"),
    diverges: r#"eagerCompletionTakesNoMoreTest step 6 Ask.last: expected {"tag":"FromFirst"}, got {"tag":"FromSecond"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Port {
  Preferred,
  First,
  Second,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Giver {
  Nowhere,
  FromPreferred,
  FromFirst,
  FromSecond,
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
  preferred_sender: Sender,
  first_sender: Sender,
  second_sender: Sender,
  preferred_asked: bool,
  first_asked: bool,
  second_asked: bool,
}

/// A sender, which gives only elements that name its input.
#[derive(Default)]
struct Upstream {
  user: PortUser,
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

  fn finish(&mut self, end: Sender, act: Act) {
    self.end = Some(end);
    self.user.act(act);
  }
}

struct Bench {
  system: RestingSystem,
  preferred: Upstream,
  first: Upstream,
  second: Upstream,
  receiver: PortUser,
}

impl Bench {
  fn new(system: RestingSystem) -> Self {
    Self {
      system,
      preferred: Upstream::default(),
      first: Upstream::default(),
      second: Upstream::default(),
      receiver: PortUser::default(),
    }
  }

  fn graph(&self, eager: bool) -> Result<RunnableGraph<NotUsed>, GraphWiringError> {
    let mut builder = GraphDsl::new();
    let merge = builder.add(MergePreferred::<u32>::new(2, eager).expect("two secondary inputs"));
    let inlets =
      [(&self.preferred, merge.preferred()), (&self.first, merge.in_port(0)), (&self.second, merge.in_port(1))];
    for (upstream, inlet) in inlets {
      let sent = builder.add(upstream.user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
      builder.connect(sent, inlet)?;
    }
    let received = builder.add(self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    builder.connect(merge.outlet(), received)?;
    let mat = builder.not_used();
    Ok(RunnableGraph::from_graph(builder.build(mat)?))
  }

  fn upstream(&mut self, port: Port) -> &mut Upstream {
    match port {
      | Port::Preferred => &mut self.preferred,
      | Port::First => &mut self.first,
      | Port::Second => &mut self.second,
    }
  }

  fn apply(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Begin" => {
        let graph = self.graph(pick(step, "eager")).expect("a closed graph");
        graph.run(&self.system.materializer).expect("a running graph");
      },
      | "Ask" => self.receiver.act(Act::Ask),
      | "Leave" => self.receiver.act(Act::CancelWithoutCause),
      | "SenderGives" => {
        let port = pick(step, "port");
        self.upstream(port).user.act(Act::Give(port as u32 + 1));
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
    let (preferred_sender, preferred_asked) = self.preferred.sees();
    let (first_sender, first_asked) = self.first.sees();
    let (second_sender, second_asked) = self.second.sees();
    Seen {
      got: receiver.got,
      last: match receiver.last {
        | 0 => Giver::Nowhere,
        | 1 => Giver::FromPreferred,
        | 2 => Giver::FromFirst,
        | 3 => Giver::FromSecond,
        | other => panic!("no sender gives {other}"),
      },
      end: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::Completed,
        | Some("failed") => Receiver::Failed,
        | Some(_) => Receiver::Left,
      },
      preferred_sender,
      first_sender,
      second_sender,
      preferred_asked,
      first_asked,
      second_asked,
    }
  }
}

struct Merged {
  threads: bool,
  bench: Bench,
}

impl Merged {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: Bench::new(RestingSystem::on_this_thread()) }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: Bench::new(RestingSystem::on_threads()) }
  }
}

impl ReplayDriver for Merged {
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

impl Driver for Merged {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Merged> for Seen {
  fn from_driver(driver: &Merged) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Merged {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn merge_preferred_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Merged::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn merge_preferred_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Merged::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn merge_preferred_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Merged::on_this_thread);
}
