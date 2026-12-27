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

//! Replays `specs/impl/graph_interpreter_abort_impl.qnt` over the islands of a real graph.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFragment, GraphStage, IslandGraph, TypedFlow},
  operators::recover::RecoverStage,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/impl/graph_interpreter_abort_impl.qnt";
const LIMIT: usize = 100;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const REASON: &str = "the actor stopped";

/// What the spec compares.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  received: usize,
  recover_saw: bool,
  ends: Vec<String>,
  stops: usize,
}

type Seen = Arc<Mutex<Observation>>;

fn end(seen: &Seen, end: &str, error: Option<&StreamError>) {
  let end = error.map(ToString::to_string).filter(|text| text != REASON).unwrap_or_else(|| end.into());
  seen.lock().expect("seen").ends.push(end);
}

struct Source;

impl OutHandler for Source {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl GraphStage for Source {
  type Shape = Outlet<i32>;
  /// Pushes an element, or completes for `None`.
  type Mat = AsyncCallback<Option<i32>>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), outs);
    logic.set_out_handler(0, Box::new(Self));
    // A rejected abort must leave the later output's terminal signal and cause unchanged.
    logic.set_boundary_abort(|_| Err(StreamError::from_message("source rejected abort")));
    let send = logic.async_callback(|cx, element| match element {
      | Some(element) => cx.push(OUT, element).map_err(StreamError::from_protocol),
      | None => {
        cx.complete(OUT);
        Ok(())
      },
    });
    Ok((logic, send))
  }
}

/// The output of the island (`ActorOutputBoundary`).
#[derive(Clone)]
struct Output(Seen);

impl InHandler for Output {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(IN)?;
    self.0.lock().expect("seen").received += 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    end(&self.0, "completed", None);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    end(&self.0, "failed", Some(&error));
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for Output {
  type Shape = Inlet<i32>;
  type Mat = AsyncCallback<()>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    _outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(ins, Vec::new());
    logic.set_in_handler(0, Box::new(self.clone()));
    let (aborted, stopped) = (self.0.clone(), self.0.clone());
    logic.set_boundary_abort(move |error| {
      end(&aborted, "aborted", Some(&error));
      Ok(())
    });
    logic.set_post_stop(move || stopped.lock().expect("seen").stops += 1);
    let ask = logic.async_callback(|cx, ()| cx.pull(IN).map_err(StreamError::from_protocol));
    Ok((logic, ask))
  }
}

struct Island {
  graph: IslandGraph,
  send: AsyncCallback<Option<i32>>,
  ask: AsyncCallback<()>,
  seen: Seen,
}

impl Island {
  fn new(boundary: bool, recovers: bool) -> Self {
    let seen = Seen::default();
    let saw = seen.clone();
    let recover = RecoverStage::new(move |error: &StreamError| {
      saw.lock().expect("seen").recover_saw |= error.to_string() == REASON;
      recovers.then_some(0_i32)
    });
    let mut dsl = GraphDsl::new();
    let source = GraphFragment::from_stage(Source);
    let source = if boundary { source.async_boundary() } else { source };
    let (from, send) = source.add_to(&mut dsl).expect("the source");
    let buffer = Attributes::input_buffer(1, 2).expect("a valid buffer");
    let flow = dsl.add_with_attributes(TypedFlow::new(recover), buffer);
    let (to, ask) = dsl.add_mat(Output(seen.clone()));
    dsl.connect(from, flow.inlet()).expect("wire");
    dsl.connect(flow.outlet(), to).expect("wire");
    let root = dsl.combine(send, ask, |send, ask| (send, ask)).expect("the callbacks");
    let closed = dsl.build(root).expect("a closed graph");
    assert_eq!(closed.cross_island_edge_count(), usize::from(boundary));
    let (graph, (send, ask)) = closed.materialize_islands(&MaterializationEnv::empty()).expect("islands");
    let mut island = Self { graph, send, ask, seen };
    island.graph.init();
    island.run();
    island
  }

  fn run(&mut self) {
    self.graph.execute(LIMIT, LIMIT);
  }
}

/// Starts without an island: the first action says which one the run has.
#[derive(Default)]
struct Abort(Option<Island>);

impl ReplayDriver for Abort {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Island::new(pick(step, "boundary"), pick(step, "recovers")));
      return Ok(());
    }
    let island = self.0.as_mut().expect("Init comes first");
    match step.action_taken() {
      | "Send" => island.send.invoke(Some(1)),
      | "Complete" => island.send.invoke(None),
      | "Ask" => island.ask.invoke(()),
      | "Abort" => island.graph.try_abort(StreamError::from_message(REASON)),
      | other => panic!("unknown action {other}"),
    }
    island.run();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("Init comes first").seen.lock().expect("seen").clone())
  }
}

impl Driver for Abort {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Abort> for Observation {
  fn from_driver(driver: &Abort) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_abort_replays_all_runs() {
  let runs = [
    ("failsThroughTheStagesTest", 4),
    ("fullBufferIsDroppedTest", 4),
    ("completedUpstreamTest", 4),
    ("recoverReplacesTest", 3),
    ("recoverWithoutDemandTest", 2),
    ("noInputBoundaryTest", 3),
    ("endedIslandTest", 5),
  ];
  replay_mbt(SPEC, &runs, Abort::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_abort_rejects_broken_traces() {
  let mutants = [
    // What the interpreter did before the fix (#2757).
    Mutant {
      name: "BugInputDoesNotFail",
      run: "failsThroughTheStagesTest",
      edits: &[("def inputFails: bool = boundary", "def inputFails: bool = false")],
      violates: ("stagesSeeTheAbort", "abort"),
      diverges: "failsThroughTheStagesTest step 3 Abort.ends: expected [\"aborted\"], got [\"failed\"]",
    },
    Mutant {
      name: "BugCompletedInputDoesNotFail",
      run: "completedUpstreamTest",
      edits: &[("def inputFails: bool = boundary", "def inputFails: bool = boundary and not(upstreamDone)")],
      violates: ("stagesSeeTheAbort", "abort"),
      diverges: "completedUpstreamTest step 3 Abort.ends: expected [\"aborted\"], got [\"failed\"]",
    },
    Mutant {
      name: "BugEveryGraphSeesTheFailure",
      run: "noInputBoundaryTest",
      edits: &[("def inputFails: bool = boundary", "def inputFails: bool = true")],
      violates: ("stagesSeeTheAbort", "abort"),
      diverges: "noInputBoundaryTest step 2 Abort.ends: expected [\"completed\"], got [\"aborted\"]",
    },
    Mutant {
      name: "BugOutputFailsTwice",
      run: "failsThroughTheStagesTest",
      edits: &[(r#"if (end == List()) ["aborted"] else end"#, r#"end.append("aborted")"#)],
      violates: ("outputEndsOnce", "abort"),
      diverges: "failsThroughTheStagesTest step 3 Abort.ends: expected [\"failed\",\"aborted\"], got [\"failed\"]",
    },
    Mutant {
      name: "BugOutputIsLeftHanging",
      run: "recoverWithoutDemandTest",
      edits: &[(r#"if (end == List()) ["aborted"] else end"#, "end")],
      violates: ("outputEndsOnce", "abort"),
      diverges: "recoverWithoutDemandTest step 1 Abort.ends: expected [], got [\"aborted\"]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Abort::default);
}
