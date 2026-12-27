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

//! 1:1 replay of the bounded-queue runs of `specs/interface/bounded_queue_contract.qnt` against
//! the state the queue keeps (`BoundedState`), read from the queue itself.
//! `tests/bounded_queue_mbt_test.rs` replays the whole spec through the public
//! API, which cannot read the state; this replay drives the same bounded
//! stage through the real `GraphInterpreter` and compares, after every step,
//! the spec's `bState` with the queue's `BoundedState`, the queued elements,
//! the delivered elements, the public completion flag, and whether the stage stopped. The negative
//! control replays the bounded defects of the spec, each of which the queue
//! rejects at the step where it changes what the queue shows.

extern crate fraktor_actor;

use std::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::String,
  sync::{Arc, Mutex},
  vec,
  vec::Vec,
};

use serde::Deserialize;

use super::{BoundedSourceQueue, BoundedState};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  flow_control::queue::{BoundedQueueStage, QueueOfferResult},
  interpreter::{Connection, GraphInterpreter},
  operators::SourceStage,
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct BoundedView {
  b_state: usize,
  b_queued: usize,
  b_delivered: usize,
  b_stopped: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  st: BoundedView,
}

type Runs = BTreeMap<String, Vec<Row>>;

struct Recording(Arc<Mutex<Vec<usize>>>);

impl InHandler for Recording {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("received").push(cx.grab(IN)?);
    Ok(())
  }
}

/// The spec's `bState` code of the queue's state.
const fn state_code(state: &BoundedState) -> usize {
  match state {
    | BoundedState::Running => 0,
    | BoundedState::NeedsActivation => 1,
    | BoundedState::Done(QueueOfferResult::QueueClosed) => 2,
    | BoundedState::Done(_) => 3,
  }
}

struct Bounded {
  graph: GraphInterpreter,
  queue: BoundedSourceQueue<usize>,
  received: Arc<Mutex<Vec<usize>>>,
  next: usize,
}

impl Bounded {
  fn new() -> Self {
    let (attrs, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, queue) = BoundedQueueStage::<usize>::new(2)
      .create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env))
      .expect("materialize");
    let received = Arc::new(Mutex::new(Vec::new()));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Recording(received.clone())));
    let mut graph = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    Self { graph, queue, received, next: 1 }
  }

  fn view(&self) -> BoundedView {
    BoundedView {
      b_state: self.queue.core.with(|core| state_code(&core.state)),
      b_queued: self.queue.size(),
      b_delivered: self.received.lock().expect("received").len(),
      b_stopped: self.graph.is_completed(),
    }
  }

  fn step(&mut self, action: &str, next: Option<&str>) -> Result<(), String> {
    match action {
      | "init" => {},
      | "boundedOffer" | "boundedOfferRejected" | "bugOfferBeyondCapacity" | "bugOfferKeepsNeedsActivation" => {
        let offered = self.queue.offer(self.next);
        self.next += 1;
        drop(offered);
      },
      | "boundedDownstreamPull" => {
        self.graph.with_stage_context(1, |cx| cx.pull(IN)).ok_or("sink")?.map_err(|e| format!("{e:?}"))?;
      },
      | "boundedPark" | "boundedCompleteStage" => {
        self.graph.execute(16);
      },
      | "boundedActivate" | "bugCompleteDiscardsQueued" => {
        if !(action == "boundedActivate" && next == Some("boundedEmit")) {
          self.graph.run_async_inputs(1, 16);
        }
      },
      | "boundedEmit" => {
        if self.graph.async_inputs().is_empty() {
          self.graph.execute(16);
        } else {
          self.graph.run_async_inputs(1, 16);
        }
      },
      | "boundedComplete" | "boundedCompleteTwice" => drop(self.queue.complete()),
      | "boundedFail" | "bugSecondCompleteOverrides" => drop(self.queue.fail(StreamError::from_message("boom"))),
      | "boundedStopOnFailure" | "bugStopKeepsQueue" => {
        self.graph.run_async_inputs(1, 16);
      },
      | "boundedDownstreamCancel" => {
        self.graph.with_stage_context(1, |cx| cx.cancel(IN, None)).ok_or("sink")?;
        self.graph.execute(16);
      },
      | other => return Err(format!("not a bounded-queue action: {other}")),
    }
    Ok(())
  }
}

/// Where a replay departs from the queue: the step, its action, what the run
/// expects, and what the queue shows.
type Departure = (usize, String, BoundedView, BoundedView);

fn replay(rows: &[Row]) -> Result<(), Box<Departure>> {
  let mut bounded = Bounded::new();
  for (index, row) in rows.iter().enumerate() {
    let next = rows.get(index + 1).map(|following| following.action.as_str());
    bounded.step(&row.action, next).unwrap_or_else(|error| panic!("step {index}: {error}"));
    assert_eq!(
      bounded.queue.is_completed(),
      matches!(row.st.b_state, 2 | 3),
      "step {index} ({}) diverged: is_completed",
      row.action
    );
    // The stage takes these pairs of spec steps in one call, so the step
    // before the second is not compared, as in `tests/bounded_queue_mbt_test.rs`.
    let atomic = matches!(
      (row.action.as_str(), next),
      ("boundedActivate", Some("boundedEmit"))
        | ("boundedEmit", Some("boundedCompleteStage"))
        | ("boundedStopOnFailure", Some("boundedActivate"))
    );
    let shown = bounded.view();
    if !atomic && shown != row.st {
      return Err(Box::new((index, row.action.clone(), row.st.clone(), shown)));
    }
  }
  Ok(())
}

fn view(b_state: usize, b_queued: usize, b_delivered: usize, b_stopped: bool) -> BoundedView {
  BoundedView { b_state, b_queued, b_delivered, b_stopped }
}

#[test]
fn bounded_queue_state_replays_the_bounded_runs() {
  let runs: Runs = serde_json::from_str(include_str!("../../../../tests/bounded_queue_traces.json")).expect("fixture");
  let bounded: Vec<_> = runs.iter().filter(|(name, _)| name.starts_with("bounded")).collect();
  assert_eq!(bounded.len(), 4, "the fixture holds the four bounded-queue runs");
  for (name, rows) in bounded {
    if let Err(departure) = replay(rows) {
      let (step, action, expected, shown) = *departure;
      panic!("{name} departs at step {step} ({action}): expected {expected:?}, the queue shows {shown:?}");
    }
  }
}

#[test]
fn bounded_queue_state_rejects_each_bounded_defect() {
  let runs: Runs =
    serde_json::from_str(include_str!("../../../../tests/bounded_queue_defects_traces.json")).expect("fixture");
  let expected = [
    // The defect queues a third element; the queue of two drops it.
    ("bugOfferBeyondCapacityTest", (3, "bugOfferBeyondCapacity", view(0, 3, 0, false), view(0, 2, 0, false))),
    // The defect stays parked after an offer; the queue runs again.
    (
      "bugOfferKeepsNeedsActivationTest",
      (3, "bugOfferKeepsNeedsActivation", view(1, 1, 0, false), view(0, 1, 0, false)),
    ),
    // The defect discards the queued element on completion; the queue keeps
    // it to drain it.
    ("bugCompleteDiscardsQueuedTest", (3, "bugCompleteDiscardsQueued", view(2, 0, 0, true), view(2, 1, 0, false))),
    // The defect keeps the queued element when the stage stops on failure.
    ("bugStopKeepsQueueTest", (3, "bugStopKeepsQueue", view(3, 1, 0, true), view(3, 0, 0, true))),
    // The defect lets a failure override a completion; the queue stays closed.
    ("bugSecondCompleteOverridesTest", (2, "bugSecondCompleteOverrides", view(3, 0, 0, false), view(2, 0, 0, false))),
  ];
  for (run, (step, action, wanted, shown)) in expected {
    let departure = replay(&runs[run]).expect_err("the queue rejects the defect");
    assert_eq!(*departure, (step, String::from(action), wanted, shown), "{run}");
  }
}
