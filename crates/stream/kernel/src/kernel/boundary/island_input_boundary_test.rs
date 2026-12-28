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

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
};
use core::cell::Cell;
use std::{
  iter::from_fn,
  mem::take,
  path::Path,
  sync::{Arc as StdArc, Mutex},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as Replay, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use super::*;
use crate::kernel::{
  boundary::IslandOutputBoundary,
  interpreter::{Connection, GraphInterpreter},
  stage::InHandler,
};

const LIMIT: usize = 100;

type Log = StdArc<Mutex<Vec<String>>>;

struct Upstream(Log);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(format!("cancelled {:?}", cause.map(|cause| cause.to_string())));
    cx.complete_stage();
    Ok(())
  }
}

struct Downstream(Log);

impl InHandler for Downstream {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push("completed".into());
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(format!("failed {error}"));
    cx.complete_stage();
    Ok(())
  }
}

/// `upstream ~> (output boundary | input boundary) ~> downstream` on two started interpreters.
fn islands() -> ([GraphInterpreter; 2], [Log; 2]) {
  let logs = [Log::default(), Log::default()];
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream(logs[0].clone())));
  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(Downstream(logs[1].clone())));
  let (output, output_logic, to_up) = IslandOutputBoundary::build(0);
  let (input, input_logic, to_down) = IslandInputBoundary::build(0, 2);
  output.connect_downstream(to_down);
  input.connect_upstream(to_up);
  let wire = || vec![Connection::new(Some((0, 0)), Some((1, 0)))];
  let mut islands = [
    GraphInterpreter::new(vec![upstream, output_logic], wire()),
    GraphInterpreter::new(vec![input_logic, downstream], wire()),
  ];
  islands.iter_mut().for_each(GraphInterpreter::init);
  islands.iter_mut().for_each(run);
  (islands, logs)
}

fn run(island: &mut GraphInterpreter) {
  island.run_async_inputs(LIMIT, LIMIT);
  island.execute(LIMIT);
}

fn taken(log: &Log) -> Vec<String> {
  take(&mut log.lock().unwrap())
}

fn reason() -> StreamError {
  StreamError::from_message("the actor stopped")
}

#[test]
fn an_abort_fails_downstream_and_cancels_a_running_upstream_without_a_cause() {
  let ([mut up, mut down], [up_log, down_log]) = islands();
  down.try_abort(reason());
  assert_eq!(taken(&down_log), ["failed the actor stopped"]);
  run(&mut up);
  assert_eq!(taken(&up_log), ["cancelled None"]);
  assert!(up.is_completed());
}

#[test]
fn an_abort_fails_an_input_that_holds_elements_of_a_completed_upstream() {
  let ([mut up, mut down], [up_log, down_log]) = islands();
  up.with_stage_context(0, |cx| {
    cx.push(OutletId::new(0), 1).expect("the prefetch");
    cx.complete(OutletId::new(0));
  });
  run(&mut up);
  run(&mut down);
  assert_eq!(taken(&down_log), [""; 0], "the element waits for demand");
  down.try_abort(reason());
  assert_eq!(taken(&down_log), ["failed the actor stopped"]);
  run(&mut up);
  assert_eq!(taken(&up_log), [""; 0], "a completed upstream is not cancelled");
}

#[test]
fn the_next_island_fails_with_the_reason_of_an_aborted_one() {
  let ([mut up, mut down], [up_log, down_log]) = islands();
  up.try_abort(reason());
  assert_eq!(taken(&up_log), [""; 0]);
  run(&mut down);
  assert_eq!(taken(&down_log), ["failed the actor stopped"]);
  assert!(down.is_completed());
}

struct PushThenSignal {
  next: usize,
  count: usize,
  marker: AsyncCallback<()>,
  complete: bool,
}

impl OutHandler for PushThenSignal {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.next += 1;
    if self.next <= self.count {
      cx.push(OutletId::new(0), self.next).expect("requested");
    } else {
      self.marker.invoke_boundary(());
      if self.complete {
        cx.complete(OutletId::new(0));
      }
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Envelopes {
  single_sends: usize,
  batch_sends: usize,
}

#[derive(Default)]
struct Wire {
  counts: Envelopes,
  before_flush: Option<Envelopes>,
  elements: Vec<usize>,
  completed: bool,
}

fn number(element: ElementPayload) -> usize {
  let element = match element {
    | ElementPayload::Boxed(element) => element,
    | ElementPayload::Cell(mut cell) => cell.take_erased().unwrap(),
  };
  *element.downcast().unwrap()
}

impl Wire {
  fn record(&mut self, event: DownstreamBoundaryEvent) {
    match event {
      | DownstreamBoundaryEvent::Next(element) => {
        self.counts.single_sends += 1;
        self.elements.push(number(element));
      },
      | DownstreamBoundaryEvent::NextBatch(mut batch) => {
        self.counts.batch_sends += 1;
        self.elements.extend(from_fn(|| batch.pop(&mut None)).map(number));
      },
      | DownstreamBoundaryEvent::Complete => self.completed = true,
      | DownstreamBoundaryEvent::Subscribed => panic!("unexpected subscription"),
      | DownstreamBoundaryEvent::Error(error) => panic!("boundary failed: {error}"),
    }
  }
}

// The callback sees the sender's envelope before IslandInputBoundary flattens it.
// The marker shares the receiver queue and is posted on the pull preceding the flush.
fn observe_wire(unbatched: bool, count: usize, complete: bool, corrupt_single: bool) -> Wire {
  let events = StdArc::new(Mutex::new(Wire::default()));
  let mut observer = StageLogic::new(vec![], vec![]);
  observer.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let seen = events.clone();
  let marker = observer.async_callback(move |_, ()| {
    let mut wire = seen.lock().unwrap();
    wire.before_flush = Some(wire.counts);
    Ok(())
  });
  let seen = events.clone();
  let wire = observer.async_callback(move |_, event| {
    let event = match event {
      | DownstreamBoundaryEvent::Next(elem) if corrupt_single => {
        let mut batch = ElementBatch::new(1);
        drop(batch.push(elem));
        DownstreamBoundaryEvent::NextBatch(batch)
      },
      | event => event,
    };
    seen.lock().unwrap().record(event);
    Ok(())
  });
  let mut receiver = GraphInterpreter::new(vec![observer], vec![]);
  receiver.init();
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(PushThenSignal { next: 0, count, marker, complete }));
  let (output, logic, request) = IslandOutputBoundary::build_with_batching(0, unbatched);
  output.connect_downstream(wire);
  let mut sender = GraphInterpreter::new(vec![source, logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  sender.init();
  request.invoke_boundary(UpstreamBoundaryEvent::RequestMore(4));
  run(&mut sender);
  run(&mut receiver);
  let wire = take(&mut *events.lock().unwrap());
  assert_eq!(wire.elements, (1..=count).collect::<Vec<_>>());
  assert_eq!(wire.completed, complete);
  wire
}

#[test]
fn unbatched_singles_precede_the_next_pull_signal_before_the_turn_flushes() {
  let wire = observe_wire(true, 2, false, false);
  assert_eq!(wire.before_flush, Some(Envelopes { single_sends: 2, batch_sends: 0 }));
}

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum Mode {
  Batched,
  Unbatched,
}

#[derive(Default)]
struct EnvelopeDriver {
  unbatched: bool,
  pushes: usize,
  last: Rc<Cell<(usize, Envelopes)>>,
  corrupt_single: bool,
}

impl ReplayDriver for EnvelopeDriver {
  type State = Envelopes;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let counts = match step.action_taken() {
      | "Init" => {
        let mode = Mode::deserialize(step.nondet_pick("mode").unwrap().clone())?;
        self.unbatched = matches!(mode, Mode::Unbatched);
        self.pushes = 0;
        Envelopes::default()
      },
      | "PushElem" | "BugUnbatchedEmitsBatch" => {
        self.pushes += 1;
        observe_wire(self.unbatched, self.pushes, false, self.corrupt_single).before_flush.unwrap()
      },
      | "Flush" | "Complete" => {
        observe_wire(self.unbatched, self.pushes, step.action_taken() == "Complete", self.corrupt_single).counts
      },
      | other => panic!("unexpected envelope action {other}"),
    };
    self.last.set((self.last.get().0 + 1, counts));
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Envelopes> {
    Ok(self.last.get().1)
  }
}

impl Driver for EnvelopeDriver {
  type State = Envelopes;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<EnvelopeDriver> for Envelopes {
  fn from_driver(driver: &EnvelopeDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

const SINGLE_FLUSH: &str = "batchedSingleElementFlushesAsSingleTest";
const WIRE_RUNS: &[&str] = &[
  SINGLE_FLUSH,
  "batchedAccumulatesUntilFlushTest",
  "unbatchedSendsEveryElementImmediatelyTest",
  "unbatchedCompleteWithEmptyBufferTest",
];

fn replay_wire(run: &str, mode: ReplayMode, driver: EnvelopeDriver) -> QuintResult {
  let gen_config = TestConfig {
    spec: "specs/interface/unbatched_input_boundary_contract.qnt".into(),
    main: None,
    test: run.into(),
    max_samples: Some(1),
    seed: "0x739".into(),
  };
  let config = Replay { test_name: run.into(), gen_config };
  match mode {
    | ReplayMode::Live => run_test(driver, config),
    | ReplayMode::Cache => ItfRunner::replay_config(Path::new(env!("CARGO_MANIFEST_DIR")), &config, driver),
  }
}

fn check_wire(mode: ReplayMode) {
  for run in WIRE_RUNS {
    replay_wire(run, mode, EnvelopeDriver::default()).unwrap();
  }
  // Mutate the sender's envelope on a normal flush, then the model's expectation on an immediate send.
  let batch = Envelopes { single_sends: 0, batch_sends: 1 };
  let single = Envelopes { single_sends: 1, batch_sends: 0 };
  for (run, corrupt_single, step, actual) in
    [(SINGLE_FLUSH, true, 2, batch), ("bugUnbatchedEmitsBatchTest", false, 1, single)]
  {
    let driver = EnvelopeDriver { corrupt_single, ..EnvelopeDriver::default() };
    let last = driver.last.clone();
    let error = replay_wire(run, mode, driver).expect_err("the replay must distinguish a singleton batch from Next");
    assert!(format!("{error:#}").to_lowercase().contains("state invariant failed"), "{run}: {error:#}");
    assert_eq!(last.get(), (step + 1, actual), "{run} diverged at the wrong step or on the wrong envelope");
  }
}

#[test]
fn unbatched_input_boundary_envelopes() {
  check_wire(ReplayMode::Cache);
}

#[test]
#[ignore = "runs the boundary envelope traces in the configured Quint mode"]
fn unbatched_input_boundary_replays_envelopes() {
  check_wire(ReplayMode::from_env().unwrap());
}
