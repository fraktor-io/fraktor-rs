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

//! Replays `specs/interface/time_window_contract.qnt` on `take_within` and `drop_within` of
//! `FlowWithContext`, in a running stream on a clock that the test moves.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    dsl::{Flow, Sink, Source},
    graph_ops::GraphFragment,
    shape::{Inlet, Outlet},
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

const SPEC: &str = "specs/interface/time_window_contract.qnt";

const TICK: Duration = Duration::from_millis(100);
const WINDOW: Duration = Duration::from_millis(200);

const RUNS: &[(&str, usize)] = &[
  ("takeGivesUntilTheWindowEndsTest", 7),
  ("takeEndsWithADemandLeftTest", 4),
  ("takeCompletesBeforeTheWindowEndsTest", 6),
  ("dropLosesTheEndOfTheWindowTest", 8),
  ("dropGivesAllAfterTheWindowTest", 9),
  ("dropCompletesBeforeTheWindowEndsTest", 2),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTakeOutlivesTheWindow",
    run: "takeEndsWithADemandLeftTest",
    edits: &[("s.now == WINDOW and s.receiver", "s.now == WINDOW + 1 and s.receiver")],
    violates: ("takeEndsWithTheWindow", "timePasses"),
    diverges: "takeEndsWithADemandLeftTest step 3 TimePasses.asked: expected true, got false",
  },
  Mutant {
    name: "BugDropGivesTheEndOfTheWindow",
    run: "dropLosesTheEndOfTheWindowTest",
    edits: &[
      ("s.now <= WINDOW", "s.now < WINDOW"),
      ("\n    .then(timePasses).then(senderGives).expect(state.got == [3] and invariant)", ""),
    ],
    violates: ("dropLosesExactlyTheWindow", "senderGives"),
    diverges: "dropLosesTheEndOfTheWindowTest step 5 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugDropLosesTheDemand",
    run: "dropLosesTheEndOfTheWindowTest",
    edits: &[
      ("if (drops(s)) { ...s, asked: true }", "if (drops(s)) { ...s, asked: false }"),
      (
        "\n    .then(timePasses).then(timePasses).then(senderGives)\
         .expect(state.got == [] and state.asked and invariant)\
         \n    .then(timePasses).then(senderGives).expect(state.got == [3] and invariant)",
        "",
      ),
    ],
    violates: ("demandReachesTheSender", "senderGives"),
    diverges: "dropLosesTheEndOfTheWindowTest step 2 SenderGives.asked: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Operator {
  TakeWithin,
  DropWithin,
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
}

/// What the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  got: Vec<u32>,
  sender: Sender,
  receiver: Receiver,
}

struct Bench {
  system: RestingSystem,
  sender: PortUser,
  receiver: PortUser,
  given: u32,
  completed: bool,
  got: Arc<Mutex<Vec<u32>>>,
}

impl Bench {
  fn start(system: RestingSystem, operator: Operator) -> Self {
    let (sender, receiver) = (PortUser::default(), PortUser::default());
    let got = Arc::new(Mutex::new(Vec::new()));
    let numbers = FlowWithContext::as_source_with_context(|number: &u32| *number);
    let windowed = match operator {
      | Operator::TakeWithin => numbers.take_within(WINDOW),
      | Operator::DropWithin => numbers.drop_within(WINDOW),
    };
    let elements = got.clone();
    let recorded = Flow::from_function(move |(element, context): (u32, u32)| {
      assert_eq!(element, context, "an element keeps its context");
      elements.lock().expect("elements").push(element);
      element
    });
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    source.via(windowed.as_flow()).via(recorded).to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, sender, receiver, given: 0, completed: false, got };
    bench.system.rest();
    bench
  }

  fn seen(&self) -> Seen {
    let (sender, receiver) = (self.sender.sight(), self.receiver.sight());
    Seen {
      asked: sender.asked && sender.output_end.is_none(),
      got: self.got.lock().expect("elements").clone(),
      sender: match sender.output_end {
        | _ if self.completed => Sender::Completed,
        | None => Sender::Sending,
        | Some(_) => Sender::Cancelled,
      },
      receiver: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::GotCompletion,
        | end => panic!("the spec has no such end: {end:?}"),
      },
    }
  }
}

struct Windowed {
  threads: bool,
  bench: Option<Bench>,
}

impl Windowed {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Windowed {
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
      | "TimePasses" => bench.system.advance(TICK),
      | "ReceiverAsks" => bench.receiver.act(Act::Ask),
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

impl Driver for Windowed {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Windowed> for Seen {
  fn from_driver(driver: &Windowed) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Windowed {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn time_window_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Windowed::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn time_window_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Windowed::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn time_window_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Windowed::on_this_thread);
}
