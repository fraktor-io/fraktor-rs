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

//! Replays `specs/interface/map_null_element_contract.qnt` on `MapStage::new_optional`, whose
//! `None` stands for Pekko's `null`, in a live graph interpreter.

use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    attributes::Attributes, dsl::Flow, graph_ops::GraphFlow, operators::MapStage, supervision::SupervisionDecider,
    traversal::NotUsed,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  accumulator_probe::Probe,
  mbt_support_test::{assert_rejects_mutants, assert_rejects_run_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/map_null_element_contract.qnt";
const FACTOR: i32 = 10;
const NULL_FAILURE: &str = "Element must not be null, rule 2.13";

const RUNS: &[(&str, usize)] = &[
  ("firstNullStopsTest", 2),
  ("nullStopsAfterAnElementTest", 3),
  ("nullResumesTest", 5),
  ("nullRestartsTest", 5),
  ("elementsPassUnderStopTest", 4),
];

/// The rest of a run whose stream a mutant ends, or leaves without a demand, too early.
const REST_OF_RESUME: (&str, &str) = (
  "\n    .then(senderGives(false)).then(senderGives(true)).then(senderGives(false)).then(senderCompletes)",
  "\n    .then(senderGives(false)).then(senderGives(true))",
);
const REST_OF_RESTART: (&str, &str) = (
  ".then(senderGives(true)).then(senderGives(true)).then(senderGives(false)).then(senderCompletes)",
  ".then(senderGives(true))",
);

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugStopSkipsTheNull",
    run: "nullStopsAfterAnElementTest",
    edits: &[("| Stop => failed(s)", "| Stop => s")],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "nullStopsAfterAnElementTest step 2 SenderGives.asked: expected true, got false",
  },
  Mutant {
    name: "BugResumeFailsTheStream",
    run: "nullResumesTest",
    edits: &[("| Resume => s", "| Resume => failed(s)"), REST_OF_RESUME],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "nullResumesTest step 2 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "nullRestartsTest",
    edits: &[("| Restart => s", "| Restart => failed(s)"), REST_OF_RESTART],
    violates: ("onlyStopFails", "senderGives"),
    diverges: "nullRestartsTest step 1 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugNullLosesTheDemand",
    run: "nullResumesTest",
    edits: &[("| Resume => s", "| Resume => { ...s, asked: false }"), REST_OF_RESUME],
    violates: ("demandReachesTheSender", "senderGives"),
    diverges: "nullResumesTest step 2 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugNullIsEmitted",
    run: "nullResumesTest",
    edits: &[("| Resume => s", "| Resume => { ...s, got: s.got.append(0) }")],
    violates: ("nullIsNeverEmitted", "senderGives"),
    diverges: "nullResumesTest step 2 SenderGives.got: expected [10,0], got [10]",
  },
  Mutant {
    name: "BugElementIsNotConverted",
    run: "elementsPassUnderStopTest",
    edits: &[("s.got.append(s.given * FACTOR)", "s.got.append(s.given)")],
    violates: ("elementsAreConverted", "senderGives"),
    diverges: "elementsPassUnderStopTest step 1 SenderGives.got: expected [1], got [10]",
  },
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotNullFailure,
}

/// What the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  got: Vec<i32>,
  receiver: Receiver,
}

/// The function of the user: a negative element has no answer.
fn converted(element: i32) -> Option<i32> {
  (element > 0).then_some(element * FACTOR)
}

fn map_stage(stage: MapStage<i32, i32>) -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(stage))
}

/// The operator under test.
fn optional_map() -> Flow<i32, i32, NotUsed> {
  map_stage(MapStage::new_optional(converted))
}

/// A wrong conversion: `None` disappears, and no decider hears of it.
fn skips_none() -> Flow<i32, i32, NotUsed> {
  FlowWithContext::<i32, i32, ()>::as_source_with_context(|_| ())
    .collect(converted)
    .as_flow()
    .via(Flow::from_function(|(element, ())| element))
}

/// A wrong conversion: `None` becomes an element.
fn emits_none() -> Flow<i32, i32, NotUsed> {
  map_stage(MapStage::new(|element| converted(element).unwrap_or_default()))
}

struct Bench {
  probe: Probe<i32, i32>,
  given: i32,
  asked: bool,
}

struct Replay {
  operator: fn() -> Flow<i32, i32, NotUsed>,
  bench: Option<Bench>,
}

impl Replay {
  const fn of(operator: fn() -> Flow<i32, i32, NotUsed>) -> Self {
    Self { operator, bench: None }
  }
}

impl ReplayDriver for Replay {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let decider = match pick(step, "strategy") {
        | Strategy::Stop => SupervisionDecider::stopping(),
        | Strategy::Resume => SupervisionDecider::resuming(),
        | Strategy::Restart => SupervisionDecider::restarting(),
      };
      let flow = (self.operator)().add_attributes(Attributes::supervision_strategy(decider));
      let mut probe = Probe::new(&flow, true);
      probe.request();
      let asked = probe.pulled();
      self.bench = Some(Bench { probe, given: 0, asked });
      return Ok(());
    }
    let bench = self.bench.as_mut().expect("Start comes first");
    match step.action_taken() {
      | "SenderGives" => {
        bench.given += 1;
        bench.probe.push(if pick(step, "toNull") { -bench.given } else { bench.given });
      },
      | "SenderCompletes" => bench.probe.finish(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    bench.asked = bench.probe.pulled();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Seen> {
    let bench = self.bench.as_ref().expect("Start comes first");
    let signals = bench.probe.signals.lock().expect("signals");
    let receiver = match (signals.completed, signals.error.as_deref()) {
      | (false, None) => Receiver::Receiving,
      | (true, None) => Receiver::GotCompletion,
      | (false, Some(NULL_FAILURE)) => Receiver::GotNullFailure,
      | end => panic!("the spec has no such end: {end:?}"),
    };
    Ok(Seen { asked: bench.asked, got: signals.values.clone(), receiver })
  }
}

impl Driver for Replay {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Seen {
  fn from_driver(driver: &Replay) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervision_recovery_optional_replays_quint() {
  replay_mbt(SPEC, RUNS, || Replay::of(optional_map));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervision_recovery_optional_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || Replay::of(optional_map));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervision_recovery_optional_rejects_a_skipped_none() {
  let divergences = [
    ("firstNullStopsTest", "step 1 SenderGives.asked: expected false, got true"),
    ("nullStopsAfterAnElementTest", "step 2 SenderGives.asked: expected false, got true"),
  ];
  assert_rejects_run_mutants(SPEC, &divergences, || Replay::of(skips_none));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervision_recovery_optional_rejects_an_emitted_none() {
  let divergences = [
    ("firstNullStopsTest", "step 1 SenderGives.asked: expected false, got true"),
    ("nullResumesTest", "step 2 SenderGives.got: expected [10], got [10,0]"),
    ("nullRestartsTest", "step 1 SenderGives.got: expected [], got [0]"),
  ];
  assert_rejects_run_mutants(SPEC, &divergences, || Replay::of(emits_none));
}
