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

//! Replays `specs/interface/stage_handler_check_contract.qnt`: materializes a graph whose stages make the
//! mistakes of the spec in their constructors, and reads the answer of the materializer.

use std::{
  collections::BTreeSet,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_stream_domain::graph_ops::PortName;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  io::IllegalStateError,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/stage_handler_check_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("aCompleteGraphRunsTest", 3),
  ("aMissingInHandlerIsNamedTest", 4),
  ("aMissingOutHandlerIsNamedTest", 4),
  ("aMissingOutHandlerAtABoundaryIsNamedTest", 4),
  ("theFirstMissingHandlerOfAStageIsNamedTest", 4),
  ("anInletIsConnectedBeforeTheOutletThatLeadsThereTest", 4),
  ("aMissingHandlerOfTheLastWireIsNamedTest", 3),
  ("aConstructorMayNotPushTest", 4),
  ("aConstructorMayNotPullTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugAnOutletIsNotChecked",
    run: "aMissingHandlerOfTheLastWireIsNamedTest",
    edits: &[("    else if (s.missing.contains(FanFirstOut)) answered(s, 4, NoHandler(FanFirstOut))\n", "")],
    violates: ("aRunningGraphHasEveryHandler", "materialize"),
    diverges: r#"aMissingHandlerOfTheLastWireIsNamedTest step 2 Materialize.answer: expected {"tag":"Runs"}, got {"tag":"NoHandler","value":{"tag":"FanFirstOut"}}"#,
  },
  Mutant {
    name: "BugAConstructorMayPull",
    run: "aConstructorMayNotPullTest",
    edits: &[("    else if (s.creation == SecondSinkPulls) answered(s, 3, NotYetInitialized)\n", "")],
    violates: ("aRunningGraphHasNoCallInAConstructor", "materialize"),
    diverges: r#"aConstructorMayNotPullTest step 3 Materialize.answer: expected {"tag":"NoHandler","value":{"tag":"SecondSinkIn"}}, got {"tag":"NotYetInitialized"}"#,
  },
  Mutant {
    name: "BugARefusedGraphStartsItsStages",
    run: "aMissingInHandlerIsNamedTest",
    edits: &[("started: if (answer == Runs) STAGES else 0", "started: created")],
    violates: ("aRefusedGraphStartsNoStage", "materialize"),
    diverges: "aMissingInHandlerIsNamedTest step 3 Materialize.started: expected 2, got 0",
  },
  Mutant {
    name: "BugTheConnectedPortIsNamed",
    run: "theFirstMissingHandlerOfAStageIsNamedTest",
    edits: &[("if (missing.contains(FanFirstOut)) FanFirstOut else FanSecondOut", "FanSecondOut")],
    violates: ("theFirstPortOfTheStageIsNamed", "materialize"),
    diverges: r#"theFirstMissingHandlerOfAStageIsNamedTest step 3 Materialize.answer: expected {"tag":"NoHandler","value":{"tag":"FanSecondOut"}}, got {"tag":"NoHandler","value":{"tag":"FanFirstOut"}}"#,
  },
  Mutant {
    name: "BugAnOutletIsCheckedAtItsStage",
    run: "aMissingOutHandlerIsNamedTest",
    edits: &[("answered(s, 2, NoHandler(SourceOut))", "answered(s, 1, NoHandler(SourceOut))")],
    violates: ("anOutletIsCheckedAtItsInlet", "materialize"),
    diverges: "aMissingOutHandlerIsNamedTest step 3 Materialize.created: expected 1, got 2",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Port {
  SourceOut,
  FanIn,
  FanFirstOut,
  FanSecondOut,
  SecondSinkIn,
  FirstSinkIn,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Creation {
  SourcePushes,
  SecondSinkPulls,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  Runs,
  NotYetInitialized,
  NoHandler(Port),
}

/// The part of the state of the spec that the owner of the graph sees.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  answer: Answer,
  created: usize,
  started: usize,
}

/// A handler that neither pulls nor pushes.
struct Resting;

impl InHandler for Resting {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Resting {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Clone, Default)]
struct Counts {
  created: Arc<AtomicUsize>,
  started: Arc<AtomicUsize>,
}

/// A stage of the graph with its ports, of which `missing` get no handler.
struct Mistaken<S> {
  name: &'static str,
  inlets: Vec<Port>,
  outlets: Vec<Port>,
  shape: fn(usize) -> S,
  missing: BTreeSet<Port>,
  creation: Option<Creation>,
  counts: Counts,
}

impl<S: 'static> GraphStage for Mistaken<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.inlets.len()
  }

  fn outlet_count(&self) -> usize {
    self.outlets.len()
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::among(self.name, "in", port, self.inlets.len())
  }

  fn outlet_name(&self, port: usize) -> PortName {
    PortName::among(self.name, "out", port, self.outlets.len())
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.counts.created.fetch_add(1, Ordering::SeqCst);
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_label(self.name);
    match self.creation {
      | Some(Creation::SourcePushes) if self.inlets.is_empty() => logic.push(OutletId::new(0), 1)?,
      | Some(Creation::SecondSinkPulls) if self.inlets == [Port::SecondSinkIn] => logic.pull(InletId::new(0))?,
      | _ => {},
    }
    for (index, _) in self.inlets.iter().enumerate().filter(|(_, port)| !self.missing.contains(port)) {
      logic.set_in_handler(index, Box::new(Resting));
    }
    for (index, _) in self.outlets.iter().enumerate().filter(|(_, port)| !self.missing.contains(port)) {
      logic.set_out_handler(index, Box::new(Resting));
    }
    let started = self.counts.started.clone();
    logic.set_pre_start(move |_| {
      started.fetch_add(1, Ordering::SeqCst);
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

/// The answer in the message of `error` (`GraphStage.scala:618-622`, `PhasedFusingActorMaterializer.scala:873-886`).
fn refusal(error: &StreamError) -> Answer {
  let message = error.downcast_ref::<IllegalStateError>().expect("an IllegalStateError").to_string();
  if message
    == "not yet initialized: only setHandler is allowed in GraphStageLogic constructor. To access materializer use \
        Source/Flow/Sink.fromMaterializer factory"
  {
    return Answer::NotYetInitialized;
  }
  // The bracket of an outlet stays open.
  let named = [
    (Port::SourceOut, "Source", "out port [Source.out"),
    (Port::FanIn, "Fan", "in port [Fan.in]"),
    (Port::FanFirstOut, "Fan", "out port [Fan.out0"),
    (Port::FanSecondOut, "Fan", "out port [Fan.out1"),
    (Port::SecondSinkIn, "SecondSink", "in port [SecondSink.in]"),
    (Port::FirstSinkIn, "FirstSink", "in port [FirstSink.in]"),
  ];
  let port = named.into_iter().find(|(_, stage, port)| {
    message
      == format!(
        "No handler defined in stage [{stage}] for {port}. All inlets and outlets must be assigned a handler with \
         setHandler in the constructor of your graph stage logic."
      )
  });
  Answer::NoHandler(port.unwrap_or_else(|| panic!("an unknown message: {message}")).0)
}

struct Checking {
  system: RestingSystem,
  islands: bool,
  missing: BTreeSet<Port>,
  creation: Option<Creation>,
  counts: Counts,
  answer: Answer,
}

impl Checking {
  fn new() -> Self {
    Self {
      system: RestingSystem::on_this_thread(),
      islands: false,
      missing: BTreeSet::new(),
      creation: None,
      counts: Counts::default(),
      answer: Answer::NotAsked,
    }
  }

  fn stage<S>(&self, name: &'static str, inlets: &[Port], outlets: &[Port], shape: fn(usize) -> S) -> Mistaken<S> {
    Mistaken {
      name,
      inlets: inlets.to_vec(),
      outlets: outlets.to_vec(),
      shape,
      missing: self.missing.clone(),
      creation: self.creation,
      counts: self.counts.clone(),
    }
  }

  fn graph(&self) -> RunnableGraph<NotUsed> {
    let sinks = if self.islands { Attributes::async_boundary() } else { Attributes::none() };
    let inlet = |stage| Inlet::<i32>::new(stage, 0);
    let outlet = |stage| Outlet::<i32>::new(stage, 0);
    let fan = |stage| (Inlet::<i32>::new(stage, 0), Outlet::<i32>::new(stage, 0), Outlet::<i32>::new(stage, 1));
    let mut builder = GraphDsl::new();
    let source = builder.add(self.stage("Source", &[], &[Port::SourceOut], outlet));
    let (fan, first, second) =
      builder.add(self.stage("Fan", &[Port::FanIn], &[Port::FanFirstOut, Port::FanSecondOut], fan));
    let second_sink = self.stage("SecondSink", &[Port::SecondSinkIn], &[], inlet);
    let second_sink = builder.add_with_attributes(second_sink, sinks.clone());
    let first_sink = builder.add_with_attributes(self.stage("FirstSink", &[Port::FirstSinkIn], &[], inlet), sinks);
    builder.connect(source, fan).expect("free ports");
    builder.connect(first, first_sink).expect("free ports");
    builder.connect(second, second_sink).expect("free ports");
    RunnableGraph::from_graph(builder.build_closed().expect("a closed graph"))
  }
}

impl ReplayDriver for Checking {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => self.islands = pick(step, "islands"),
      | "Forget" => {
        self.missing.insert(pick(step, "port"));
      },
      | "CallInConstructor" => self.creation = Some(pick(step, "creation")),
      | "Materialize" => {
        let outcome = self.graph().run(&self.system.materializer);
        self.answer = outcome.map_or_else(|error| refusal(&error), |_| Answer::Runs);
      },
      // The model has ended: the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let [created, started] = [&self.counts.created, &self.counts.started].map(|count| count.load(Ordering::SeqCst));
    Ok(Seen { answer: self.answer, created, started })
  }
}

impl Driver for Checking {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Checking> for Seen {
  fn from_driver(driver: &Checking) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_handler_check_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Checking::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_handler_check_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Checking::new);
}
