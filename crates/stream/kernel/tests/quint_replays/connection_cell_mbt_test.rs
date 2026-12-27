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

//! Replays `specs/impl/connection_cell_impl.qnt` on the connection between two stages of a real `GraphInterpreter`
//! (#101).
//!
//! The elements count themselves, and the allocator of this binary counts their memory blocks.

use std::sync::Arc;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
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

const SPEC: &str = "specs/impl/connection_cell_impl.qnt";
const CACHE: &str = "connection_cell_impl";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SOURCE: usize = 0;
const SINK: usize = 1;
const EVENTS: usize = 100;

const RUNS: &[(&str, usize)] = &[
  ("aCellIsUsedAgainTest", 9),
  ("aPullDropsTheUngrabbedElementTest", 7),
  ("aCellForAnotherTypeMakesWayTest", 11),
  ("aBoxPassesBesideTheSpareTest", 15),
  ("aGrabWithoutTheTypeNeedsABoxTest", 9),
  ("aCancellationDropsThePendingElementTest", 5),
  ("aCancellationDropsTheUngrabbedElementTest", 6),
  ("anIgnoredPushStoresNothingTest", 5),
  ("aCompletionKeepsTheElementTest", 6),
  ("aFailureKeepsTheElementTest", 7),
  ("aGrabbableElementOutlivesItsStagesTest", 7),
  ("aFinishedInterpreterKeepsNothingTest", 5),
];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantPullKeepsTheElementTest", "step 4 Pull.held: expected 1, got 0"),
  ("mutantCancelLeavesThePendingElementTest", "step 3 Cancel.held: expected 1, got 0"),
  ("mutantEndDropsTheElementTest", "step 4 End.held: expected 0, got 1"),
  ("mutantReleaseKeepsTheSpareTest", "step 4 Release.kept: expected 1, got 0"),
];

/// An element that counts itself.
#[repr(align(32))]
struct Element<const PADDING: usize> {
  _alive: Arc<()>,
  _padding: [u8; PADDING],
}

type Small = Element<0>;
type Other = Element<40>;
type Large = Element<72>;

const _: () = assert!(align_of::<Small>() == ELEMENT_ALIGN);
const _: () = assert!(size_of::<Small>() == 32 && size_of::<Other>() == 64 && size_of::<Large>() == 96);

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Small,
  Other,
  Large,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  held: usize,
  kept: usize,
  blocks: usize,
  seen: Seen,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  has_pending: bool,
  has_available: bool,
}

/// Leaves every step to the driver.
struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

fn push_as<const PADDING: usize>(cx: &mut StageContext<'_>, alive: Arc<()>, is_boxed: bool) {
  let element = Element::<PADDING> { _alive: alive, _padding: [0; PADDING] };
  let pushed = if is_boxed { cx.push_any(OUT, Box::new(element)) } else { cx.push(OUT, element) };
  pushed.expect("the source sees a demand");
}

fn grab_as<const PADDING: usize>(cx: &mut StageContext<'_>) {
  if let Err(refused) = cx.grab::<Element<PADDING>>(IN).map(drop) {
    assert_eq!(refused.to_string(), "stream element type mismatch on grab");
  }
}

/// `source ~> sink`, both moved by the driver alone.
struct Line {
  graph: GraphInterpreter,
  alive: Arc<()>,
  /// The blocks that this thread had allocated and freed before.
  before: (usize, usize),
}

impl Line {
  fn new() -> Self {
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Silent));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Silent));
    // The sink stops at `Release` and not at the end of its port, so that it can still grab.
    sink.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    let connection = Connection::new(Some((SOURCE, 0)), Some((SINK, 0)));
    let mut graph = GraphInterpreter::new(vec![source, sink], vec![connection]);
    graph.init();
    Self { graph, alive: Arc::new(()), before: element_blocks() }
  }

  fn at(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, act).expect("the stage has not stopped");
  }

  fn settle(&mut self) {
    self.graph.execute(EVENTS);
  }

  fn push(&mut self, element: Kind, is_boxed: bool) {
    let alive = self.alive.clone();
    self.at(SOURCE, |cx| match element {
      | Kind::Small => push_as::<0>(cx, alive, is_boxed),
      | Kind::Other => push_as::<40>(cx, alive, is_boxed),
      | Kind::Large => push_as::<72>(cx, alive, is_boxed),
    });
  }

  fn end(&mut self, is_failure: bool) {
    self.at(SOURCE, |cx| if is_failure { cx.fail(OUT, StreamError::from_message("failed")) } else { cx.complete(OUT) });
  }

  fn release(&mut self) {
    self.settle();
    self.at(SINK, |cx| cx.set_keep_going(false));
    assert!(self.graph.is_completed(), "both stages have stopped");
  }
}

#[derive(Default)]
struct ConnectionCell(Option<Line>);

impl ReplayDriver for ConnectionCell {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Line::new());
      return Ok(());
    }
    let line = self.0.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Pull" => {
        line.at(SINK, |cx| cx.pull(IN).expect("an open port without a demand"));
        line.settle();
      },
      | "Push" => line.push(pick(step, "element"), pick(step, "isBoxed")),
      | "PushToLeaver" => line.push(pick(step, "element"), false),
      | "Deliver" => line.settle(),
      | "Grab" => {
        let wanted = pick(step, "wanted");
        line.at(SINK, |cx| match wanted {
          | Kind::Small => grab_as::<0>(cx),
          | Kind::Other => grab_as::<40>(cx),
          | Kind::Large => grab_as::<72>(cx),
        });
      },
      | "GrabBoxed" => line.at(SINK, |cx| drop(cx.grab_any(IN).expect("an element"))),
      | "Cancel" => line.at(SINK, |cx| cx.cancel(IN, None)),
      | "End" => line.end(pick(step, "isFailure")),
      | "Release" => line.release(),
      | "Clear" => line.graph.finish(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let line = self.0.as_ref().expect("`Init` comes first");
    let connection = line.graph.connection(0);
    let has_available = connection.has_available_element();
    let (allocated, freed) = element_blocks();
    let blocks = allocated - line.before.0;
    Ok(Observation {
      held: Arc::strong_count(&line.alive) - 1,
      kept: blocks - (freed - line.before.1),
      blocks,
      seen: Seen { has_pending: connection.has_any_payload() && !has_available, has_available },
    })
  }
}

impl Driver for ConnectionCell {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ConnectionCell> for Observation {
  fn from_driver(driver: &ConnectionCell) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn connection_cell_follows_the_runs() {
  replay_mbt(SPEC, RUNS, ConnectionCell::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn connection_cell_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, ConnectionCell::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn connection_cell_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, ConnectionCell::default);
}

#[test]
fn connection_cell_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, ConnectionCell::default);
}
