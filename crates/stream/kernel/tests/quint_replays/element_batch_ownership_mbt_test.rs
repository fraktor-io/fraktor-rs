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

//! Replays `specs/impl/element_batch_ownership_impl.qnt` on two islands of a materialized graph (#101).
//!
//! The elements count themselves, and the allocator of this binary counts their memory blocks. What a batch holds
//! before its flush shows only inside a turn, so every step up to the flush runs in a new graph.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage, IslandGraph},
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  element_blocks::{element_blocks, ELEMENT_ALIGN},
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
  },
};

const SPEC: &str = "specs/impl/element_batch_ownership_impl.qnt";
const CACHE: &str = "element_batch_ownership_impl";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const UPSTREAM: usize = 0;
const DOWNSTREAM: usize = 1;
const EVENTS: usize = 100;
/// More than a run pushes, so that the source sees one more pull behind its last element.
const DEMAND: u32 = 8;

const RUNS: &[(&str, usize)] = &[
  ("elementsOfOneTypeShareARunTest", 12),
  ("anotherTypeKeepsItsCellTest", 12),
  ("aBoxLeavesTheRunWholeTest", 12),
  ("aRunGoesOnBehindABoxTest", 12),
  ("aBoxKeepsItsPlaceTest", 12),
  ("aBoxInFrontOfARunTest", 12),
  ("aSingleElementLeavesTheRunBehindTest", 8),
  ("aCompletionWaitsForTheBufferTest", 10),
  ("aFailureDropsTheBufferTest", 9),
  ("aCancellationDropsBufferAndConnectionTest", 10),
  ("anAbortDropsARunInFlightTest", 6),
  ("anAbortDropsAMixedBatchInFlightTest", 6),
  ("anAbortDropsBufferAndConnectionTest", 9),
];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantPushLeavesTheElementInItsCellTest", "step 1 Push.held: expected 2, got 1"),
  ("mutantOtherElementGetsLostTest", "step 2 Push.held: expected 1, got 2"),
  ("mutantOtherElementIsDoubledTest", "step 2 Push.held: expected 3, got 2"),
  ("mutantBoxBreaksUpTheRunTest", "step 3 Push.kept: expected 5, got 3"),
  ("mutantReceiveBreaksUpTheRunTest", "step 5 Receive.kept: expected 5, got 3"),
  ("mutantReceiveTakesTheLastTest", "step 6 Grab.got: expected 2, got 1"),
  ("mutantPullLosesAnElementTest", "step 5 Pull.held: expected 1, got 2"),
  ("mutantCompletionDropsTheBufferTest", "step 5 Hear.held: expected 0, got 2"),
  ("mutantFailureKeepsTheBufferTest", "step 5 Hear.held: expected 2, got 0"),
  ("mutantCancelKeepsTheBufferTest", "step 5 Cancel.held: expected 2, got 0"),
  ("mutantAbortForgetsTheEventTest", "step 4 Abort.held: expected 2, got 0"),
  ("mutantAbortForgetsTheConnectionTest", "step 5 Abort.held: expected 1, got 0"),
  ("mutantReleaseKeepsTheRunTest", "step 4 Release.kept: expected 1, got 0"),
];

/// An element that knows its number and counts itself.
#[repr(align(32))]
struct Element<const PADDING: usize> {
  number: u32,
  _alive: Arc<()>,
  _padding: [u8; PADDING],
}

const _: () = assert!(align_of::<Element<0>>() == ELEMENT_ALIGN);
const _: () = assert!(size_of::<Element<0>>() == 32 && size_of::<Element<40>>() == 64);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Form {
  Small,
  Other,
  InBox,
}

/// How the source ends behind its last element.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum End {
  Running,
  Completing,
  Failing,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Observation {
  held: usize,
  kept: usize,
  got: u32,
}

/// What the stages and the driver share.
struct Crossing {
  alive: Arc<()>,
  /// The blocks that this thread had allocated and freed before.
  before: (usize, usize),
  /// The elements and blocks before the flush.
  unflushed: Observation,
  got: u32,
  sink: Option<AsyncCallback<Command>>,
}

impl Crossing {
  fn observe(&self) -> Observation {
    let (allocated, freed) = element_blocks();
    Observation {
      held: Arc::strong_count(&self.alive) - 1,
      kept: (allocated - self.before.0) - (freed - self.before.1),
      got: self.got,
    }
  }
}

type Shared = Arc<Mutex<Crossing>>;

fn element<const PADDING: usize>(number: u32, alive: Arc<()>) -> Element<PADDING> {
  Element { number, _alive: alive, _padding: [0; PADDING] }
}

/// Pushes one element for each pull, and looks at the boundary on the pull behind the last one.
#[derive(Clone)]
struct Burst {
  shared: Shared,
  forms: Vec<Form>,
  end: End,
  pushed: usize,
}

impl OutHandler for Burst {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut crossing = self.shared.lock().unwrap();
    let Some(form) = self.forms.get(self.pushed) else {
      crossing.unflushed = crossing.observe();
      match self.end {
        | End::Running => {},
        | End::Completing => cx.complete(OUT),
        | End::Failing => cx.fail(OUT, StreamError::from_message("failed")),
      }
      return Ok(());
    };
    self.pushed += 1;
    let number = u32::try_from(self.pushed).expect("a short run");
    let alive = crossing.alive.clone();
    match form {
      | Form::Small => cx.push(OUT, element::<0>(number, alive)),
      | Form::Other => cx.push(OUT, element::<40>(number, alive)),
      | Form::InBox => cx.push_any(OUT, Box::new(element::<0>(number, alive))),
    }
    .map_err(StreamError::from_protocol)
  }
}

impl GraphStage for Burst {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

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
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_out_handler(0, Box::new(self.clone()));
    // An island that is completed gives its memory back, and the model keeps both islands until the abort.
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    Ok((logic, NotUsed))
  }
}

#[derive(Clone, Copy)]
enum Command {
  Pull,
  Grab(Form),
  Cancel,
}

/// Leaves every step to the driver.
#[derive(Clone)]
struct CommandedSink(Shared);

impl InHandler for CommandedSink {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

impl GraphStage for CommandedSink {
  type Mat = NotUsed;
  type Shape = Inlet<u32>;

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
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_in_handler(0, Box::new(self.clone()));
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    let shared = self.0.clone();
    let callback = logic.async_callback(move |cx, command| {
      match command {
        | Command::Pull => cx.pull(IN).map_err(StreamError::from_protocol)?,
        | Command::Cancel => cx.cancel(IN, None),
        | Command::Grab(form) => {
          let number = match form {
            | Form::Small | Form::InBox => cx.grab::<Element<0>>(IN)?.number,
            | Form::Other => cx.grab::<Element<40>>(IN)?.number,
          };
          shared.lock().unwrap().got = number;
        },
      }
      Ok(())
    });
    self.0.lock().unwrap().sink = Some(callback);
    Ok((logic, NotUsed))
  }
}

/// `source ~> sink` with an island boundary between them.
struct Islands {
  /// `None` once it is released.
  graph: Option<IslandGraph>,
  shared: Shared,
}

impl Islands {
  /// Runs the turn of the upstream, which ends with the flush.
  fn after_the_burst(forms: &[Form], end: End, is_pulled: bool) -> Self {
    let shared = Arc::new(Mutex::new(Crossing {
      alive: Arc::new(()),
      before: element_blocks(),
      unflushed: Observation::default(),
      got: 0,
      sink: None,
    }));
    let mut builder = GraphDsl::new();
    let source = builder.add(Burst { shared: shared.clone(), forms: forms.to_vec(), end, pushed: 0 });
    let attributes = Attributes::async_boundary().and(&Attributes::input_buffer(1, DEMAND).unwrap());
    let sink = builder.add_with_attributes(CommandedSink(shared.clone()), attributes);
    builder.connect(source, sink).unwrap();
    let (graph, _) = builder.build_closed().unwrap().materialize_islands(&MaterializationEnv::empty()).unwrap();
    assert_eq!(graph.cross_island_edge_count(), 1);
    let mut islands = Self { graph: Some(graph), shared };
    islands.graph().init();
    if is_pulled {
      islands.command(Command::Pull);
    }
    islands.graph().step_island(UPSTREAM, 1, EVENTS);
    islands
  }

  fn graph(&mut self) -> &mut IslandGraph {
    self.graph.as_mut().expect("`Release` comes last")
  }

  fn command(&mut self, command: Command) {
    let sink = self.shared.lock().unwrap().sink.clone();
    sink.expect("the stage was created").invoke(command);
    self.take_input();
  }

  /// The downstream island takes one input out of its queue.
  fn take_input(&mut self) {
    self.graph().step_island(DOWNSTREAM, 1, EVENTS);
  }

  fn observe(&self) -> Observation {
    self.shared.lock().unwrap().observe()
  }
}

#[derive(Default)]
struct ElementBatchOwnership {
  forms: Vec<Form>,
  is_pulled: bool,
  /// The islands behind the flush.
  islands: Option<Islands>,
  seen: Observation,
}

impl ElementBatchOwnership {
  fn unflushed(&self) -> Observation {
    let islands = Islands::after_the_burst(&self.forms, End::Running, self.is_pulled);
    let crossing = islands.shared.lock().unwrap();
    crossing.unflushed
  }

  fn after_the_flush(&mut self, step: &dyn StepView) -> Observation {
    let islands = self.islands.as_mut().expect("`Flush` comes first");
    match step.action_taken() {
      | "Receive" | "Hear" => islands.take_input(),
      | "Pull" => islands.command(Command::Pull),
      | "Grab" => islands.command(Command::Grab(self.forms[self.seen.got as usize])),
      | "Cancel" => islands.command(Command::Cancel),
      | "Abort" => islands.graph().try_abort(StreamError::from_message("aborted")),
      | "Release" => {
        // The callback of the sink leads into the graph.
        drop(islands.shared.lock().unwrap().sink.take());
        drop(islands.graph.take());
      },
      | other => panic!("unknown action {other}"),
    }
    islands.observe()
  }
}

impl ReplayDriver for ElementBatchOwnership {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.seen = match step.action_taken() {
      | "Init" => {
        *self = Self::default();
        self.unflushed()
      },
      | "Push" => {
        self.forms.push(pick(step, "form"));
        self.unflushed()
      },
      | "Pull" if self.islands.is_none() => {
        self.is_pulled = true;
        self.unflushed()
      },
      | "Flush" => {
        let islands = Islands::after_the_burst(&self.forms, pick(step, "end"), self.is_pulled);
        self.islands.insert(islands).observe()
      },
      | _ => self.after_the_flush(step),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen)
  }
}

impl Driver for ElementBatchOwnership {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ElementBatchOwnership> for Observation {
  fn from_driver(driver: &ElementBatchOwnership) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn element_batch_ownership_follows_the_runs() {
  replay_mbt(SPEC, RUNS, ElementBatchOwnership::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn element_batch_ownership_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, ElementBatchOwnership::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn element_batch_ownership_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, ElementBatchOwnership::default);
}

#[test]
fn element_batch_ownership_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, ElementBatchOwnership::default);
}
