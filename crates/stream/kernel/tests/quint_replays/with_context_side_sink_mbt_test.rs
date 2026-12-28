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

//! Replays `specs/interface/with_context_side_sink_contract.qnt` on `also_to`, `also_to_context`,
//! `wire_tap` and `wire_tap_context` of `FlowWithContext`, in a running stream whose sender, main
//! receiver and side sink do only what the spec says.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    dsl::{Flow, Sink, Source},
    graph_ops::GraphFragment,
    shape::{Inlet, Outlet},
    traversal::{Keep, NotUsed},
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

const SPEC: &str = "specs/interface/with_context_side_sink_contract.qnt";

const CONTEXT: u32 = 10;
const FLOW_VALUE: u32 = 7;
const SINK_VALUE: u32 = 8;
const NEXT_VALUE: u32 = 9;

const RUNS: &[(&str, usize)] = &[
  ("alsoToWaitsForBothTest", 8),
  ("alsoToContextGivesTheContextTest", 4),
  ("alsoToEndsWithTheSideTest", 3),
  ("alsoToEndsWithTheMainTest", 3),
  ("tapKeepsTheLastElementTest", 10),
  ("tapContextGivesTheContextTest", 4),
  ("tapGoesOnWithoutTheSideTest", 4),
  ("tapEndsWithTheMainTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugContextSinkGetsTheElement",
    run: "alsoToContextGivesTheContextTest",
    edits: &[
      (
        "sideGot: s.sideGot.append(partOf(s.operator, element)) }\n    else",
        "sideGot: s.sideGot.append(element) }\n    else",
      ),
      ("state.sideGot == [11] and state.mainGot ==", "state.sideGot == [1] and state.mainGot =="),
    ],
    violates: ("sideGetsItsPart", "senderGives"),
    diverges: "alsoToContextGivesTheContextTest step 3 SenderGives.sideGot: expected [1], got [11]",
  },
  Mutant {
    name: "BugAlsoToDoesNotHoldBack",
    run: "alsoToWaitsForBothTest",
    edits: &[
      ("(s.sideWants or not(holdsBack(s.operator)))", "true"),
      (
        ".then(mainAsks).expect(not(state.asked) and invariant)\n    .then(sideAsks).then(senderGives)",
        ".then(mainAsks).then(sideAsks).then(senderGives)",
      ),
    ],
    violates: ("onlyAlsoToHoldsBack", "mainAsks"),
    diverges: "alsoToWaitsForBothTest step 1 MainAsks.asked: expected true, got false",
  },
  Mutant {
    name: "BugTapHoldsBack",
    run: "tapGoesOnWithoutTheSideTest",
    edits: &[
      ("(s.sideWants or not(holdsBack(s.operator)))", "s.sideWants"),
      (
        ".expect(state.asked and state.main == Receiving and invariant)\n    .then(senderGives)\
        .expect(state.mainGot.length() == 1 and state.sideGot == [] and invariant)",
        "",
      ),
    ],
    violates: ("onlyAlsoToHoldsBack", "mainAsks"),
    diverges: "tapGoesOnWithoutTheSideTest step 1 MainAsks.asked: expected false, got true",
  },
  Mutant {
    name: "BugAlsoToGoesOnWithoutTheSide",
    run: "alsoToEndsWithTheSideTest",
    edits: &[("if (holdsBack(s.operator)) ended(s) else s", "s")],
    violates: ("onlyAlsoToEndsWithTheSide", "sideLeaves"),
    diverges: "alsoToEndsWithTheSideTest step 2 SideLeaves.main: expected {\"tag\":\"Receiving\"}, got {\"tag\":\"GotCompletion\"}",
  },
  Mutant {
    name: "BugTapEndsWithTheSide",
    run: "tapGoesOnWithoutTheSideTest",
    edits: &[
      ("if (holdsBack(s.operator)) ended(s) else s", "ended(s)"),
      ("\n    .then(senderGives).expect(state.mainGot.length() == 1 and state.sideGot == [] and invariant)", ""),
    ],
    violates: ("onlyAlsoToEndsWithTheSide", "sideLeaves"),
    diverges: "tapGoesOnWithoutTheSideTest step 2 SideLeaves.asked: expected false, got true",
  },
  Mutant {
    name: "BugTheValueIsThatOfTheSink",
    run: "tapEndsWithTheMainTest",
    edits: &[(
      "values: { flow: FLOW_VALUE, next: NEXT_VALUE },\n    given: 0",
      "values: { flow: SINK_VALUE, next: NEXT_VALUE },\n    given: 0",
    )],
    violates: ("theValueIsThatOfTheFlows", "init"),
    diverges: "tapEndsWithTheMainTest step 0 Start.values: expected {\"flow\":8,\"next\":9}, got {\"flow\":7,\"next\":9}",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  AlsoTo,
  AlsoToContext,
  WireTap,
  WireTapContext,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Sender {
  Sending,
  Completed,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Pair {
  element: u32,
  context: u32,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Values {
  flow: u32,
  next: u32,
}

/// What the three neighbours of the operator see, and what the stream materialized.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  values: Values,
  asked: bool,
  main_got: Vec<Pair>,
  side_got: Vec<u32>,
  sender: Sender,
  main: Receiver,
  side: Receiver,
}

/// The sink that `user` moves.
fn sink_of(user: &PortUser) -> Sink<u32, NotUsed> {
  Sink::from_graph(GraphFragment::from_stage(user.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))))
}

fn end_of(user: &PortUser) -> Receiver {
  match user.sight().input_end {
    | None => Receiver::Receiving,
    | Some("completed") => Receiver::GotCompletion,
    | Some("left") => Receiver::Left,
    | end => panic!("the spec has no such end: {end:?}"),
  }
}

struct Bench {
  system: RestingSystem,
  values: Values,
  sender: PortUser,
  main: PortUser,
  side: PortUser,
  given: u32,
  completed: bool,
  main_got: Arc<Mutex<Vec<Pair>>>,
  side_got: Arc<Mutex<Vec<u32>>>,
}

impl Bench {
  fn start(system: RestingSystem, operator: Operator) -> Self {
    let (sender, main, side) = (PortUser::default(), PortUser::default(), PortUser::default());
    let (main_got, side_got) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
    let (pairs, parts) = (main_got.clone(), side_got.clone());
    let side_sink = Flow::from_function(move |part: u32| {
      parts.lock().expect("parts").push(part);
      part
    })
    .to_mat(sink_of(&side), Keep::right)
    .map_materialized_value(|_| SINK_VALUE);
    let numbers =
      FlowWithContext::as_source_with_context(|number: &u32| number + CONTEXT).map_materialized_value(|_| FLOW_VALUE);
    let watched = match operator {
      | Operator::AlsoTo => numbers.also_to(side_sink),
      | Operator::AlsoToContext => numbers.also_to_context(side_sink),
      | Operator::WireTap => numbers.wire_tap(side_sink),
      | Operator::WireTapContext => numbers.wire_tap_context(side_sink),
    };
    let next = FlowWithContext::<(u32, u32), u32, u32>::identity().map_materialized_value(|_| NEXT_VALUE);
    let recorded = Flow::from_function(move |(element, context)| {
      pairs.lock().expect("pairs").push(Pair { element, context });
      element
    });
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let (flow, next) = source
      .via_mat(watched.via_mat(next, Keep::both).as_flow(), Keep::right)
      .via(recorded)
      .to(sink_of(&main))
      .run(&system.materializer)
      .expect("a running stream");
    let values = Values { flow, next };
    let mut bench = Self { system, values, sender, main, side, given: 0, completed: false, main_got, side_got };
    bench.system.rest();
    bench
  }

  fn seen(&self) -> Seen {
    let sender = self.sender.sight();
    Seen {
      values: self.values,
      asked: sender.asked && sender.output_end.is_none(),
      main_got: self.main_got.lock().expect("pairs").clone(),
      side_got: self.side_got.lock().expect("parts").clone(),
      sender: match sender.output_end {
        | _ if self.completed => Sender::Completed,
        | None => Sender::Sending,
        | Some(_) => Sender::Cancelled,
      },
      main: end_of(&self.main),
      side: end_of(&self.side),
    }
  }
}

struct Watched {
  threads: bool,
  bench: Option<Bench>,
}

impl Watched {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Watched {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "operator")));
      return Ok(());
    }
    let bench = self.bench.as_mut().expect("Start comes first");
    match step.action_taken() {
      | "MainAsks" => bench.main.act(Act::Ask),
      | "SideAsks" => bench.side.act(Act::Ask),
      | "MainLeaves" => bench.main.act(Act::CancelWithoutCause),
      | "SideLeaves" => bench.side.act(Act::CancelWithoutCause),
      | "SenderGives" => {
        bench.given += 1;
        bench.sender.act(Act::Give(bench.given));
      },
      | "SenderCompletes" => {
        bench.completed = true;
        bench.sender.act(Act::Complete);
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    bench.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Watched {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Watched> for Seen {
  fn from_driver(driver: &Watched) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Watched {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_side_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Watched::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_side_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Watched::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn with_context_side_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Watched::on_this_thread);
}
