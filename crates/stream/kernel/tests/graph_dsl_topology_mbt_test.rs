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

//! Replays `specs/interface/graph_dsl_topology_contract.qnt` on a `GraphDsl` with a merge, a broadcast,
//! two sources and two sinks: which ports each arrow takes, what a refused arrow says, that the builder
//! goes on after it, and which graphs it builds (#1891, #3588).

extern crate fraktor_actor;

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use fraktor_stream_domain::graph_ops::GraphWiringError;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  graph_ops::{
    junction::{Broadcast, Merge},
    GraphDsl,
  },
  shape::{self, Shape, UniformFanInShape, UniformFanOutShape},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::to_value;

const SPEC: &str = "specs/interface/graph_dsl_topology_contract.qnt";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Outlet {
  FirstSource,
  SecondSource,
  MergeOut,
  BroadcastOut0,
  BroadcastOut1,
}

const OUTLETS: [Outlet; 5] =
  [Outlet::FirstSource, Outlet::SecondSource, Outlet::MergeOut, Outlet::BroadcastOut0, Outlet::BroadcastOut1];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Inlet {
  MergeIn0,
  MergeIn1,
  BroadcastIn,
  FirstSink,
  SecondSink,
}

const INLETS: [Inlet; 5] = [Inlet::MergeIn0, Inlet::MergeIn1, Inlet::BroadcastIn, Inlet::FirstSink, Inlet::SecondSink];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  NotWired,
  Wired,
  OutletTaken(Outlet),
  InletTaken(Inlet),
  NoFreeInlet,
  NoFreeOutlet,
  AttributesRefused,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Exposure {
  ClosedShape,
  OpenPorts,
  EveryPort,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Graph {
  Unbuilt,
  Built(Exposure),
  Refused(Exposure),
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  open_outs: BTreeSet<Outlet>,
  open_ins: BTreeSet<Inlet>,
  outcome: Outcome,
  graph: Graph,
}

/// The builder that the replay drives.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Builder {
  /// `GraphDsl` as it is.
  Real,
  /// `GraphDsl` behind a guard that repeats the first refusal for every later arrow (#3588).
  Poisoned,
}

/// The ports that a shape exposes, in any number.
struct ExposedPorts {
  inlets: Vec<shape::Inlet<i32>>,
  outlets: Vec<shape::Outlet<i32>>,
}

impl Shape for ExposedPorts {
  fn reindex(&self, offset: usize) -> Self {
    Self {
      inlets: self.inlets.iter().map(|inlet| inlet.reindex(offset)).collect(),
      outlets: self.outlets.iter().map(|outlet| outlet.reindex(offset)).collect(),
    }
  }

  fn inlet_ports(&self) -> Vec<(usize, usize)> {
    self.inlets.iter().flat_map(Shape::inlet_ports).collect()
  }

  fn outlet_ports(&self) -> Vec<(usize, usize)> {
    self.outlets.iter().flat_map(Shape::outlet_ports).collect()
  }
}

struct Topology {
  /// `None` once the graph is built or refused.
  builder: Option<GraphDsl>,
  sources: [shape::Outlet<i32>; 2],
  sinks: [shape::Inlet<i32>; 2],
  merge: UniformFanInShape<i32>,
  broadcast: UniformFanOutShape<i32>,
  seen: Observation,
}

impl Topology {
  fn new() -> Self {
    let mut b = GraphDsl::new();
    let merge = b.add(Merge::new(2, false).unwrap());
    let broadcast = b.add(Broadcast::new(2, false).unwrap());
    // Sources of two kinds, whose outlets have names of their own.
    let sources = [Source::from_vec(vec![1, 2, 3]), Source::single(4)].map(|source| {
      let (outlet, mat) = source.graph().add_to(&mut b).unwrap();
      b.discard(mat).unwrap();
      outlet
    });
    let sinks = [(); 2].map(|()| {
      let (inlet, mat) = Sink::ignore().graph().add_to(&mut b).unwrap();
      b.discard(mat).unwrap();
      inlet
    });
    let seen = Observation {
      open_outs: BTreeSet::from(OUTLETS),
      open_ins: BTreeSet::from(INLETS),
      outcome: Outcome::NotWired,
      graph: Graph::Unbuilt,
    };
    Self { builder: Some(b), sources, sinks, merge, broadcast, seen }
  }

  fn outlet(&self, port: Outlet) -> shape::Outlet<i32> {
    match port {
      | Outlet::FirstSource => self.sources[0],
      | Outlet::SecondSource => self.sources[1],
      | Outlet::MergeOut => self.merge.outlet(),
      | Outlet::BroadcastOut0 => self.broadcast.out(0),
      | Outlet::BroadcastOut1 => self.broadcast.out(1),
    }
  }

  fn inlet(&self, port: Inlet) -> shape::Inlet<i32> {
    match port {
      | Inlet::MergeIn0 => self.merge.in_port(0),
      | Inlet::MergeIn1 => self.merge.in_port(1),
      | Inlet::BroadcastIn => self.broadcast.inlet(),
      | Inlet::FirstSink => self.sinks[0],
      | Inlet::SecondSink => self.sinks[1],
    }
  }

  /// Runs one arrow, and reads the ports and the message of the error if it is refused.
  fn wire(&mut self, arrow: impl FnOnce(&mut GraphDsl, &Self) -> Result<(), GraphWiringError>) {
    let mut builder = self.builder.take().expect("the graph is not built yet");
    let wired = arrow(&mut builder, self);
    self.seen.outcome = wired.map_or_else(|error| outcome_of(&error.to_string()), |()| Outcome::Wired);
    self.seen.open_outs = OUTLETS.into_iter().filter(|port| !builder.is_outlet_wired(self.outlet(*port))).collect();
    self.seen.open_ins = INLETS.into_iter().filter(|port| !builder.is_inlet_wired(self.inlet(*port))).collect();
    self.builder = Some(builder);
  }

  fn build(&mut self, exposure: Exposure) {
    let mut builder = self.builder.take().expect("the graph is not built yet");
    let root = builder.not_used();
    let built = match exposure {
      | Exposure::ClosedShape => builder.build(root).is_ok(),
      | Exposure::OpenPorts => {
        let shape = self.exposing(self.seen.open_outs.iter().copied(), self.seen.open_ins.iter().copied());
        builder.build_partial(shape, root).is_ok()
      },
      | Exposure::EveryPort => builder.build_partial(self.exposing(OUTLETS, INLETS), root).is_ok(),
    };
    self.seen.graph = if built { Graph::Built(exposure) } else { Graph::Refused(exposure) };
  }

  fn exposing(
    &self,
    outlets: impl IntoIterator<Item = Outlet>,
    inlets: impl IntoIterator<Item = Inlet>,
  ) -> ExposedPorts {
    ExposedPorts {
      inlets: inlets.into_iter().map(|port| self.inlet(port)).collect(),
      outlets: outlets.into_iter().map(|port| self.outlet(port)).collect(),
    }
  }
}

/// What a refused arrow says, read from the message that a user sees (`Graph.scala:1719,1721,1832,1840,1950`).
fn outcome_of(message: &str) -> Outcome {
  match message {
    | "[IterableSource.out] is already connected" => Outcome::OutletTaken(Outlet::FirstSource),
    | "[single.out] is already connected" => Outcome::OutletTaken(Outlet::SecondSource),
    | "[Merge.out] is already connected" => Outcome::OutletTaken(Outlet::MergeOut),
    | "[Broadcast.out0] is already connected" => Outcome::OutletTaken(Outlet::BroadcastOut0),
    | "[Broadcast.out1] is already connected" => Outcome::OutletTaken(Outlet::BroadcastOut1),
    | "[Merge.in0] is already connected" => Outcome::InletTaken(Inlet::MergeIn0),
    | "[Merge.in1] is already connected" => Outcome::InletTaken(Inlet::MergeIn1),
    | "[Broadcast.in] is already connected" => Outcome::InletTaken(Inlet::BroadcastIn),
    | "no more inlets free on UniformFanInShape(Merge)" => Outcome::NoFreeInlet,
    | "no more outlets free on UniformFanOutShape(Broadcast)" => Outcome::NoFreeOutlet,
    | "Cannot set attributes on chained ops from a junction output port" => Outcome::AttributesRefused,
    // Both sinks are of one kind, so their inlets have one name. The scenarios use only the first one twice.
    | "[ForeachSink.in] is already connected" => Outcome::InletTaken(Inlet::FirstSink),
    | message => panic!("unexpected message: {message}"),
  }
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  /// The state of the model is on the left, the one of the implementation on the right.
  fn eq(&self, actual: &Self) -> bool {
    if self.state == actual.state {
      return true;
    }
    let (expected, observed) = (to_value(&self.state).unwrap(), to_value(&actual.state).unwrap());
    let field = ["outcome", "openOuts", "openIns", "graph"].into_iter().find(|key| expected[*key] != observed[*key]);
    let field = field.expect("a field that differs");
    let mut progress = actual.progress.as_ref().expect("implementation state").borrow_mut();
    let message = format!(
      "step {} {}.{field}: expected {}, got {}",
      progress.steps - 1,
      progress.action,
      tags(&expected[field]),
      tags(&observed[field])
    );
    progress.difference.get_or_insert(message);
    false
  }
}

/// The names of the variants in `value`, without the JSON around them.
fn tags(value: &serde_json::Value) -> String {
  match value {
    | serde_json::Value::Array(items) => format!("[{}]", items.iter().map(tags).collect::<Vec<_>>().join(", ")),
    | value => {
      let tag = value["tag"].as_str().expect("a sum type");
      value.get("value").map_or_else(|| tag.to_owned(), |inner| format!("{tag}({})", tags(inner)))
    },
  }
}

struct TopologyDriver {
  topology: Topology,
  kind: Builder,
  progress: Rc<RefCell<Progress>>,
}

impl TopologyDriver {
  fn apply(&mut self, step: &dyn StepView) {
    fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
      let value = step.nondet_pick(name).unwrap_or_else(|| panic!("no value for {name}"));
      T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{name}: {error}"))
    }
    let topology = &mut self.topology;
    let refused = !matches!(topology.seen.outcome, Outcome::NotWired | Outcome::Wired);
    let action = step.action_taken();
    if self.kind == Builder::Poisoned && refused && !matches!(action, "Build" | "Idle") {
      return;
    }
    match action {
      | "Init" => *topology = Topology::new(),
      | "Connect" => {
        let (from, to) = (pick(step, "from"), pick(step, "to"));
        topology.wire(|b, ports| b.from(ports.outlet(from)).to(ports.inlet(to)));
      },
      | "ToFanIn" => {
        let from = pick(step, "from");
        topology.wire(|b, ports| b.from(ports.outlet(from)).to_fan_in(&ports.merge).map(|_| ()));
      },
      | "FromFanOut" => {
        let to = pick(step, "to");
        topology.wire(|b, ports| b.to(ports.inlet(to)).from_fan_out(&ports.broadcast).map(|_| ()));
      },
      | "FromFanIn" => {
        let (to, from) = (pick(step, "to"), pick(step, "from"));
        topology.wire(|b, ports| b.to(ports.inlet(to)).from_fan_in(&ports.merge)?.from(ports.outlet(from)));
      },
      | "SetAttributes" => {
        let outlet = topology.merge.outlet();
        topology.wire(|b, _| b.from(outlet).with_attributes(Attributes::none()).map(|_| ()));
      },
      | "Build" => topology.build(pick(step, "exposure")),
      | "Idle" => {},
      | action => panic!("unknown action {action}"),
    }
  }
}

impl ReplayDriver for TopologyDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    {
      let mut progress = self.progress.borrow_mut();
      progress.steps += 1;
      progress.action = step.action_taken().to_owned();
    }
    self.apply(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    Ok(Compared { state: self.topology.seen.clone(), progress: Some(self.progress.clone()) })
  }
}

impl State<TopologyDriver> for Compared {
  fn from_driver(driver: &TopologyDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for TopologyDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays `run` and returns its number of states, or the first field in which the builder differs.
fn replay(run: &str, kind: Builder, mode: ReplayMode) -> Result<usize, String> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: None,
      test: run.into(),
      max_samples: Some(1),
      seed: "0x3588".into(),
    },
  };
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = TopologyDriver { topology: Topology::new(), kind, progress: progress.clone() };
  let result = match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  let mut report = progress.borrow_mut();
  match (result, report.difference.take()) {
    | (Ok(()), None) => Ok(report.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (status, difference) => panic!("{run}: replay status {status:?}, difference {difference:?}"),
  }
}

fn replay_runs(mode: ReplayMode) {
  for (run, states) in [
    ("fullFanInTest", 5),
    ("fullFanOutTest", 6),
    ("wiringGoesOnAfterEveryRefusalTest", 14),
    ("reverseArrowsThroughAFanInTest", 5),
    ("reverseArrowsFromATakenOutletTest", 4),
    ("hiddenOpenPortIsRefusedTest", 3),
    ("wiredPortInTheShapeIsRefusedTest", 3),
    ("everyPortStaysOpenTest", 2),
  ] {
    assert_eq!(replay(run, Builder::Real, mode), Ok(states), "{run}");
  }
}

fn reject_mutants(mode: ReplayMode) {
  for (run, kind, difference) in [
    ("mutantDoubleWireTest", Builder::Real, "step 2 Connect.outcome: expected Wired, got InletTaken(FirstSink)"),
    (
      "mutantPoisonedTest",
      Builder::Real,
      "step 3 Connect.outcome: expected OutletTaken(FirstSource), got Wired",
    ),
    (
      "mutantInletFirstTest",
      Builder::Real,
      "step 2 Connect.outcome: expected InletTaken(FirstSink), got OutletTaken(FirstSource)",
    ),
    (
      "mutantFullMergeIsNotWiredTest",
      Builder::Real,
      "step 3 FromFanIn.openOuts: expected [MergeOut, BroadcastOut0, BroadcastOut1], got [BroadcastOut0, BroadcastOut1]",
    ),
    ("mutantHiddenOpenPortTest", Builder::Real, "step 1 Build.graph: expected Built(ClosedShape), got Refused(ClosedShape)"),
    // A builder that takes no arrow after a refusal does not follow the contract.
    (
      "wiringGoesOnAfterEveryRefusalTest",
      Builder::Poisoned,
      "step 3 Connect.outcome: expected InletTaken(MergeIn0), got OutletTaken(FirstSource)",
    ),
    (
      "reverseArrowsThroughAFanInTest",
      Builder::Poisoned,
      "step 3 Connect.outcome: expected Wired, got OutletTaken(MergeOut)",
    ),
  ] {
    assert_eq!(replay(run, kind, mode), Err(difference.to_owned()), "{run}");
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn graph_dsl_topology_runs_replay() {
  replay_runs(ReplayMode::from_env().unwrap());
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn graph_dsl_topology_rejects_broken_modes() {
  reject_mutants(ReplayMode::from_env().unwrap());
}

/// The same from the cached traces, which need no Quint, so that a plain `cargo test` notices a divergence.
#[test]
fn graph_dsl_topology_follows_the_cached_traces() {
  replay_runs(ReplayMode::Cache);
  reject_mutants(ReplayMode::Cache);
}
