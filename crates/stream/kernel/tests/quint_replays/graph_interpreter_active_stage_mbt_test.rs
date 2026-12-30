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

//! Replays `specs/impl/graph_interpreter_active_stage_impl.qnt` on a real `GraphInterpreter` with a source and a sink.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering::SeqCst},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/impl/graph_interpreter_active_stage_impl.qnt";
const CACHE: &str = "graph_interpreter_active_stage_impl";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SOURCE: usize = 0;
const SINK: usize = 1;

const RUNS: &[(&str, usize)] = &[
  ("aSuspendedInterpreterNamesTheLastStageTest", 6),
  ("anEventLimitStopsBetweenTheStagesTest", 4),
  ("aChasedPushNamesTheSinkTest", 3),
  ("aReleasedStageLosesItsNameTest", 5),
  ("theReleaseOfAnotherStageLeavesTheNameTest", 6),
  ("aCancellationReleasesTheSourceTest", 5),
  ("aCallbackNamesItsStageTest", 7),
  ("aFailedStageLosesItsNameTest", 5),
  ("aPanickingStageLosesItsNameTest", 3),
  ("aPanicOutsideAHandlerReachesTheCallerTest", 5),
];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantForgetsAfterTheEventTest", "step 2 Execute.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Source\"}"),
  (
    "mutantForgetsAfterTheCallbackTest",
    "step 1 CallBack.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Sink\"}",
  ),
  ("mutantReleaseKeepsTheNameTest", "step 3 End.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"NoStage\"}"),
  ("mutantReleaseTakesAnotherNameTest", "step 3 End.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Sink\"}"),
  ("mutantFinishKeepsTheNameTest", "step 3 Finish.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"NoStage\"}"),
  ("mutantBlamesTheNamedStageTest", "step 3 Execute.hasUnwound: expected false, got true"),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Upstream {
  Waits,
  Replies,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Downstream {
  Takes,
  Fails,
  Panics,
  Breaks,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Active {
  NoStage,
  Source,
  Sink,
}

/// The event in the queue. The replay sees only whether there is one.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Event {
  Idle,
  Pull,
  Push,
  Ended,
  Cancelled,
}

impl From<Event> for bool {
  fn from(event: Event) -> Self {
    !matches!(event, Event::Idle)
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  active: Active,
  #[serde(rename(deserialize = "event"), deserialize_with = "is_suspended")]
  is_suspended: bool,
  source_released: bool,
  sink_released: bool,
  is_finished: bool,
  has_unwound: bool,
  ran: usize,
}

fn is_suspended<'de, D: serde::Deserializer<'de>>(event: D) -> Result<bool, D::Error> {
  Event::deserialize(event).map(bool::from)
}

/// An element whose `Drop` panics once the sink has asked for it.
struct Element(Arc<AtomicBool>);

impl Drop for Element {
  fn drop(&mut self) {
    assert!(!self.0.swap(false, SeqCst), "the element broke");
  }
}

struct Source {
  upstream: Upstream,
  breaks: Arc<AtomicBool>,
}

impl OutHandler for Source {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.upstream == Upstream::Replies {
      cx.push(OUT, Element(self.breaks.clone())).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

struct Sink {
  downstream: Downstream,
  breaks: Arc<AtomicBool>,
}

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.downstream {
      | Downstream::Takes => cx.grab::<Element>(IN).map(drop),
      | Downstream::Fails => {
        cx.grab::<Element>(IN)?;
        Err(StreamError::from_message("the sink failed"))
      },
      | Downstream::Panics => panic!("the sink panicked"),
      | Downstream::Breaks => {
        self.breaks.store(true, SeqCst);
        Err(StreamError::from_message("the sink failed"))
      },
    }
  }
}

fn callback_of(logic: &mut StageLogic) -> AsyncCallback<bool> {
  logic.async_callback(
    |_, is_failing| {
      if is_failing {
        Err(StreamError::from_message("the callback failed"))
      } else {
        Ok(())
      }
    },
  )
}

/// `source ~> sink`, with a callback into each.
struct Line {
  graph: GraphInterpreter,
  breaks: Arc<AtomicBool>,
  source: AsyncCallback<bool>,
  sink: AsyncCallback<bool>,
  ran: usize,
  has_unwound: bool,
}

impl Line {
  fn new(upstream: Upstream, downstream: Downstream) -> Self {
    let breaks = Arc::new(AtomicBool::new(false));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Source { upstream, breaks: breaks.clone() }));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Sink { downstream, breaks: breaks.clone() }));
    let callbacks = (callback_of(&mut source), callback_of(&mut sink));
    let connection = Connection::new(Some((SOURCE, 0)), Some((SINK, 0)));
    let mut graph = GraphInterpreter::new(vec![source, sink], vec![connection]);
    graph.init();
    Self { graph, breaks, source: callbacks.0, sink: callbacks.1, ran: 0, has_unwound: false }
  }

  fn at(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, act).expect("the stage still runs");
  }

  fn execute(&mut self, limit: usize) {
    let graph = &mut self.graph;
    let ran = catch_unwind(AssertUnwindSafe(|| graph.execute(limit)));
    self.has_unwound = ran.is_err();
    self.ran = ran.unwrap_or(0);
  }

  fn call_back(&mut self, stage: Active, is_failing: bool) {
    let callback = if stage == Active::Source { &self.source } else { &self.sink };
    callback.invoke(is_failing);
    assert_eq!(self.graph.run_async_inputs(1, 0), 1, "the callback ran");
  }
}

#[derive(Default)]
struct ActiveStage(Option<Line>);

impl ReplayDriver for ActiveStage {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Line::new(pick(step, "upstream"), pick(step, "downstream")));
      return Ok(());
    }
    let line = self.0.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Ask" => line.at(SINK, |cx| cx.pull(IN).expect("an open port without a demand")),
      | "Give" => {
        let element = Element(line.breaks.clone());
        line.at(SOURCE, |cx| cx.push(OUT, element).expect("the source sees a demand"));
      },
      | "End" => line.at(SOURCE, |cx| cx.complete(OUT)),
      | "Leave" => line.at(SINK, |cx| cx.cancel(IN, None)),
      | "Execute" => line.execute(pick(step, "limit")),
      | "CallBack" => line.call_back(pick(step, "stage"), pick(step, "isFailing")),
      | "Finish" => line.graph.finish(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let line = self.0.as_ref().expect("`Init` comes first");
    let graph = &line.graph;
    Ok(Observation {
      active: match graph.active_stage() {
        | None => Active::NoStage,
        | Some(SOURCE) => Active::Source,
        | Some(_) => Active::Sink,
      },
      is_suspended: graph.is_suspended(),
      source_released: graph.stage(SOURCE).is_finalized(),
      sink_released: graph.stage(SINK).is_finalized(),
      is_finished: graph.is_finished(),
      has_unwound: line.has_unwound,
      ran: line.ran,
    })
  }
}

impl Driver for ActiveStage {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ActiveStage> for Observation {
  fn from_driver(driver: &ActiveStage) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_active_stage_follows_the_runs() {
  replay_mbt(SPEC, RUNS, ActiveStage::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_active_stage_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, ActiveStage::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn graph_interpreter_active_stage_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, ActiveStage::default);
}

#[test]
fn graph_interpreter_active_stage_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, ActiveStage::default);
}
