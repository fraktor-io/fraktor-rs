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

//! Replays `specs/interface/closing_push_order_contract.qnt` on a real `GraphInterpreter` with `source ~> relay ~> sink`.
//!
//! One step of the model is `execute(1)`, which never chases. The relay takes its element in `on_push`, or in a read
//! that `on_pull` has installed.
//!
//! Two answers also have a path of their own in the interpreter: the panic of a supervised function, which unwinds out
//! of `on_push`, and the push that a delayed cancellation ignores. There no handler of the test runs, so the change of
//! the ports tells which event the relay got.

use std::{
  panic::panic_any,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_stream_domain::port::{PortPhase, PortState};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{FlowStage, MapStage},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/interface/closing_push_order_contract.qnt";
const CACHE: &str = "closing_push_order_contract";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SINK: usize = 2;

const RUNS: &[(&str, usize)] = &[
  ("theLastElementComesBeforeTheEndTest", 14),
  ("theFailureComesBehindTheElementTest", 8),
  ("theSinkAsksAgainBeforeTheEndTest", 9),
  ("theSinkAsksAfterTheEndTest", 9),
  ("theRelayCompletesItselfTest", 8),
  ("theRelayIgnoresTheElementTest", 7),
  ("theRelayFailsItselfTest", 7),
  ("theRelayThrowsTest", 6),
  ("theRelayThrowsBeforeTheFailureTest", 11),
];

/// The runs whose relay has a path of its own in the interpreter.
const OWN_PATHS: &[(&str, usize)] = &[("theRelayIgnoresTheElementTest", 7), ("theRelayFailsItselfTest", 7)];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  (
    "mutantClosingEventGoesFirstTest",
    "step 5 RunOne.called: expected {\"tag\":\"RelayEnded\"}, got {\"tag\":\"SinkPushed\"}",
  ),
  ("mutantClosingEventIsLostTest", "step 5 RunOne.is_suspended: expected false, got true"),
  ("mutantThrownPushGoesBackTest", "step 5 RunOne.is_suspended: expected true, got false"),
  ("mutantHandledFailureSkipsTheQueueTest", "step 5 RunOne.is_suspended: expected false, got true"),
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  PassesOn,
  PassesOnAndCompletes,
  Ignores,
  FailsItself,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Ending {
  Completes,
  Breaks,
}

/// How the relay takes its element.
#[derive(Clone, Copy)]
enum Takes {
  InItsHandler,
  InARead,
  OnAnOwnPath,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Handler {
  #[default]
  Nobody,
  SourcePulled,
  RelayPulled,
  RelayPushed,
  RelayEnded,
  SinkPushed,
  SinkEnded,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  InReady,
  Pulling,
  OutReady,
  Pushing,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Port {
  phase: Phase,
  in_closed: bool,
  out_closed: bool,
  in_failed: bool,
}

impl From<PortState> for Port {
  fn from(state: PortState) -> Self {
    let phase = match state.phase {
      | PortPhase::InReady => Phase::InReady,
      | PortPhase::Pulling => Phase::Pulling,
      | PortPhase::OutReady => Phase::OutReady,
      | PortPhase::Pushing => Phase::Pushing,
    };
    Self { phase, in_closed: state.in_closed, out_closed: state.out_closed, in_failed: state.in_failed }
  }
}

/// The queue of the model. The replay sees only whether an event waits.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Queue {
  Empty,
  In,
  Out,
  InThenOut,
  OutThenIn,
}

fn is_suspended<'de, D: serde::Deserializer<'de>>(queue: D) -> Result<bool, D::Error> {
  Queue::deserialize(queue).map(|queue| !matches!(queue, Queue::Empty))
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  called: Handler,
  input: Port,
  output: Port,
  #[serde(rename(deserialize = "queue"), deserialize_with = "is_suspended")]
  is_suspended: bool,
  taken: usize,
}

/// What the handlers of the three stages saw.
#[derive(Default)]
struct Sight {
  called: Handler,
  taken: usize,
}

type Shared = Arc<Mutex<Sight>>;

fn called(sight: &Shared, handler: Handler) {
  let mut sight = sight.lock().expect("sight");
  assert_eq!(sight.called, Handler::Nobody, "one event calls one handler, and then {handler:?}");
  sight.called = handler;
}

struct Source {
  sight: Shared,
  ending: Ending,
  left: usize,
}

impl OutHandler for Source {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    called(&self.sight, Handler::SourcePulled);
    self.left -= 1;
    cx.push(OUT, self.left).map_err(StreamError::from_protocol)?;
    if self.left == 0 {
      match self.ending {
        | Ending::Completes => cx.complete(OUT),
        | Ending::Breaks => cx.fail(OUT, StreamError::from_message("the source broke")),
      }
    }
    Ok(())
  }
}

#[derive(Clone)]
struct Relay {
  sight: Shared,
  answer: Answer,
  takes: Takes,
}

impl Relay {
  fn take(&self, cx: &mut StageContext<'_>, element: usize) -> Result<(), StreamError> {
    called(&self.sight, Handler::RelayPushed);
    let answer = if element > 0 { Answer::PassesOn } else { self.answer };
    match answer {
      | Answer::PassesOn => cx.push(OUT, element).map_err(StreamError::from_protocol),
      | Answer::PassesOnAndCompletes => {
        cx.push(OUT, element).map_err(StreamError::from_protocol)?;
        cx.complete_stage();
        Ok(())
      },
      | Answer::Ignores => Ok(()),
      | Answer::FailsItself => {
        cx.fail_stage(StreamError::from_message("the relay fails itself"));
        Ok(())
      },
      | Answer::Throws => panic_any(StreamError::from_message("the relay throws")),
    }
  }
}

impl InHandler for Relay {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    self.take(cx, element)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    called(&self.sight, Handler::RelayEnded);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    called(&self.sight, Handler::RelayEnded);
    cx.fail_stage(error);
    Ok(())
  }
}

impl OutHandler for Relay {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    called(&self.sight, Handler::RelayPulled);
    match self.takes {
      | Takes::InItsHandler | Takes::OnAnOwnPath => cx.pull(IN).map_err(StreamError::from_protocol),
      | Takes::InARead => {
        let relay = self.clone();
        cx.read_n::<usize>(IN, 1, move |cx, elements| relay.take(cx, elements[0]), |_, _| Ok(()))
      },
    }
  }
}

/// `Map` whose function panics under the default decider, which stops.
fn panicking_map() -> StageLogic {
  let map = MapStage::<usize, usize>::new(|_| panic_any(StreamError::from_message("the function panics")));
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  map.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).expect("the map").0
}

/// Asks for an element and cancels at once, but the cancellation waits for a timer that never fires here.
struct CancelsLater;

impl OutHandler for CancelsLater {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)?;
    cx.cancel(IN, None);
    Ok(())
  }
}

fn cancels_later(handler: Relay) -> StageLogic {
  let mut logic = StageLogic::new(vec![0], vec![1]);
  let strategy = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage);
  logic.set_attributes(&Attributes::cancellation_strategy(strategy));
  logic.set_in_handler(0, Box::new(handler));
  logic.set_out_handler(0, Box::new(CancelsLater));
  logic
}

/// The event that took the ports of the relay from `before` to `after`.
fn event_of_the_relay(before: [PortState; 2], after: [PortState; 2]) -> Handler {
  let ([input, output], [input_after, output_after]) = (before, after);
  if output.phase == PortPhase::Pulling && output_after.phase == PortPhase::OutReady {
    Handler::RelayPulled
  } else if input.phase == PortPhase::Pushing && input_after.phase == PortPhase::InReady {
    Handler::RelayPushed
  } else if !input.in_closed && input_after.in_closed {
    Handler::RelayEnded
  } else {
    Handler::Nobody
  }
}

struct Sink(Shared);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<usize>(IN)?;
    called(&self.0, Handler::SinkPushed);
    self.0.lock().expect("sight").taken += 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    called(&self.0, Handler::SinkEnded);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    called(&self.0, Handler::SinkEnded);
    cx.complete_stage();
    Ok(())
  }
}

struct Line {
  graph: GraphInterpreter,
  sight: Shared,
  takes: Takes,
}

impl Line {
  fn new(takes: Takes, answer: Answer, ending: Ending, elements: usize) -> Self {
    let sight = Shared::default();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Source { sight: sight.clone(), ending, left: elements }));
    let handler = Relay { sight: sight.clone(), answer, takes };
    let relay = match (takes, answer) {
      | (Takes::OnAnOwnPath, Answer::FailsItself) => panicking_map(),
      | (Takes::OnAnOwnPath, Answer::Ignores) => cancels_later(handler),
      | (Takes::OnAnOwnPath, _) => panic!("{answer:?} has no path of its own"),
      | _ => {
        let mut relay = StageLogic::new(vec![0], vec![1]);
        relay.set_in_handler(0, Box::new(handler.clone()));
        relay.set_out_handler(0, Box::new(handler));
        relay
      },
    };
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Sink(sight.clone())));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((SINK, 0)))];
    let mut graph = GraphInterpreter::new(vec![source, relay, sink], connections);
    graph.init();
    Self { graph, sight, takes }
  }

  fn ports(&self) -> [PortState; 2] {
    [self.graph.port_state(0), self.graph.port_state(1)]
  }

  fn play(&mut self, action: &str) {
    self.sight.lock().expect("sight").called = Handler::Nobody;
    match action {
      | "SinkAsks" => {
        let asked = self.graph.with_stage_context(SINK, |cx| cx.pull(IN));
        asked.expect("the sink runs").expect("the sink has not asked yet");
      },
      // What the event did shows in the state, so that a queue that is empty too early is a divergence.
      | "RunOne" => {
        let before = self.ports();
        self.graph.execute(1);
        let event = event_of_the_relay(before, self.ports());
        if matches!(self.takes, Takes::OnAnOwnPath) && event != Handler::Nobody {
          called(&self.sight, event);
        }
      },
      | "Idle" => assert!(self.graph.is_completed(), "every stage has stopped"),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn seen(&self) -> Seen {
    let sight = self.sight.lock().expect("sight");
    let [input, output] = self.ports();
    Seen {
      called: sight.called,
      input: input.into(),
      output: output.into(),
      is_suspended: self.graph.is_suspended(),
      taken: sight.taken,
    }
  }
}

struct ClosingPushOrder {
  takes: Takes,
  line: Option<Line>,
}

impl ClosingPushOrder {
  const fn in_its_handler() -> Self {
    Self { takes: Takes::InItsHandler, line: None }
  }

  const fn in_a_read() -> Self {
    Self { takes: Takes::InARead, line: None }
  }

  const fn on_an_own_path() -> Self {
    Self { takes: Takes::OnAnOwnPath, line: None }
  }
}

impl ReplayDriver for ClosingPushOrder {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let (answer, ending) = (pick(step, "relay"), pick(step, "ending"));
      self.line = Some(Line::new(self.takes, answer, ending, pick(step, "elements")));
    } else {
      self.line.as_mut().expect("a run starts with `Begin`").play(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.line.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for ClosingPushOrder {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ClosingPushOrder> for Seen {
  fn from_driver(driver: &ClosingPushOrder) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn closing_push_order_replays_the_runs() {
  replay_mbt(SPEC, RUNS, ClosingPushOrder::in_its_handler);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn closing_push_order_replays_the_runs_with_reads() {
  replay_mbt(SPEC, RUNS, ClosingPushOrder::in_a_read);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn closing_push_order_replays_the_runs_on_own_paths() {
  replay_mbt(SPEC, OWN_PATHS, ClosingPushOrder::on_an_own_path);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn closing_push_order_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, ClosingPushOrder::in_its_handler);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn closing_push_order_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, ClosingPushOrder::in_its_handler);
  replay_cached_runs(CACHE, RUNS, ClosingPushOrder::in_a_read);
  replay_cached_runs(CACHE, OWN_PATHS, ClosingPushOrder::on_an_own_path);
}

#[test]
fn closing_push_order_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, ClosingPushOrder::in_its_handler);
}
