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

//! Replays `specs/interface/map_async_user_panic_contract.qnt` over `MapAsyncStage` and `MapAsyncUnorderedStage` on
//! `GraphInterpreter`, with user functions and futures that panic.

use std::{
  collections::BTreeMap,
  future::Future,
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::{
  async_map::{map_async::MapAsyncStage, map_async_unordered::MapAsyncUnorderedStage},
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/map_async_user_panic_contract.qnt";
const EVENT_LIMIT: usize = 1_000;
const PARALLELISM: i32 = 2;

/// The fields of the spec that the production code answers for.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  emitted: Vec<i64>,
  decided: i64,
  pulled: bool,
  outcome: String,
}

type Shared = Arc<Mutex<Observation>>;

/// One element: what the user's function and future do for it is `how` of the spec's `Push`.
struct Element {
  id: i64,
  how: String,
}

#[derive(Default)]
struct Pending {
  outcome: Option<String>,
  waker: Option<Waker>,
}

/// The future of one element. It panics when it is polled after it was ready or had panicked.
struct UserFuture {
  id: i64,
  how: String,
  pending: Arc<Mutex<Pending>>,
}

impl Future for UserFuture {
  type Output = Result<i64, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.how == "pending" {
      let mut pending = self.pending.lock().expect("pending");
      let Some(outcome) = pending.outcome.take() else {
        pending.waker = Some(cx.waker().clone());
        return Poll::Pending;
      };
      drop(pending);
      self.how = outcome;
    }
    match mem::replace(&mut self.how, "done".into()).as_str() {
      | "ready" => Poll::Ready(Ok(self.id)),
      | "panics" | "panicsAtOnce" => panic!("future panicked"),
      | other => panic!("polled again after it was {other}"),
    }
  }
}

struct Upstream(Shared);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observation").pulled = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().expect("observation").pulled = false;
    cx.cancel_stage(cause);
    Ok(())
  }
}

/// Takes every element at once.
struct Downstream(Shared);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let id: i64 = cx.grab(InletId::new(0))?;
    self.0.lock().expect("observation").emitted.push(id);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observation").outcome = "completed".into();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("observation").outcome = error.to_string();
    Ok(())
  }
}

/// `upstream -> mapAsync(2) or mapAsyncUnordered(2) -> downstream`.
struct Graph {
  interpreter: GraphInterpreter,
  seen: Shared,
  futures: Arc<Mutex<BTreeMap<i64, Arc<Mutex<Pending>>>>>,
  next_id: i64,
}

impl Graph {
  fn new(ordered: bool, stops: bool) -> Self {
    let seen =
      Arc::new(Mutex::new(Observation { emitted: Vec::new(), decided: 0, pulled: false, outcome: "running".into() }));
    let decisions = seen.clone();
    let decider = SupervisionDecider::on_error_continue(
      move |_error| {
        decisions.lock().expect("observation").decided += 1;
        !stops
      },
      |_error| {},
    );
    let futures: Arc<Mutex<BTreeMap<i64, Arc<Mutex<Pending>>>>> = Arc::default();
    let made = futures.clone();
    let f = move |Element { id, how }: Element| {
      assert!(how != "callPanics", "call panicked");
      let pending: Arc<Mutex<Pending>> = Arc::default();
      made.lock().expect("futures").insert(id, pending.clone());
      Ok(UserFuture { id, how, pending })
    };
    let stage = if ordered {
      MapAsyncStage::new(PARALLELISM, f).unwrap().with_supervision_decider(decider).build_stage_logic(0, 1).0
    } else {
      MapAsyncUnorderedStage::new(PARALLELISM, f).unwrap().with_supervision_decider(decider).build_stage_logic(0, 1).0
    };
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Upstream(seen.clone())));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(Downstream(seen.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![source, stage, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    let mut graph = Self { interpreter, seen, futures, next_id: 1 };
    graph.settle();
    graph
  }

  fn settle(&mut self) {
    self.interpreter.execute(EVENT_LIMIT);
    while !self.interpreter.async_inputs().is_empty() {
      let queued = self.interpreter.async_inputs().len();
      self.interpreter.run_async_inputs(queued, EVENT_LIMIT);
    }
  }

  fn push(&mut self, how: String) {
    self.seen.lock().expect("observation").pulled = false;
    let element = Element { id: self.next_id, how };
    self.next_id += 1;
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), element))
      .expect("upstream")
      .expect("the stage pulled");
    self.settle();
  }

  fn wake(&mut self, id: i64, how: String) {
    let pending = self.futures.lock().expect("futures")[&id].clone();
    let waker = {
      let mut pending = pending.lock().expect("pending");
      pending.outcome = Some(how);
      pending.waker.take()
    };
    waker.expect("the stage polled the future").wake();
    self.settle();
  }

  fn finish(&mut self) {
    self.seen.lock().expect("observation").pulled = false;
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("upstream");
    self.settle();
  }
}

/// Starts without a graph: the first action says which stage and which decider to run.
#[derive(Default)]
struct UserPanics(Option<Graph>);

impl UserPanics {
  fn graph(&mut self) -> &mut Graph {
    self.0.as_mut().expect("Init comes first")
  }
}

impl ReplayDriver for UserPanics {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.0 = Some(Graph::new(pick(step, "ordered"), pick(step, "stops"))),
      | "Push" => self.graph().push(pick(step, "how")),
      | "Wake" => self.graph().wake(pick(step, "id"), pick(step, "how")),
      | "Finish" => self.graph().finish(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let graph = self.0.as_ref().expect("Init comes first");
    Ok(graph.seen.lock().expect("observation").clone())
  }
}

impl Driver for UserPanics {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<UserPanics> for Observation {
  fn from_driver(driver: &UserPanics) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_async_user_panic_replays_all_runs() {
  let runs = [
    ("orderedResumeTest", 7),
    ("unorderedResumeTest", 7),
    ("orderedLatePanicTest", 6),
    ("unorderedLatePanicTest", 6),
    ("droppedElementFreesItsPlaceTest", 3),
    ("orderedCallStopTest", 2),
    ("unorderedCallStopTest", 2),
    ("orderedFutureStopTest", 2),
    ("unorderedFutureStopTest", 2),
    ("orderedLateStopTest", 4),
    ("unorderedLateStopTest", 4),
  ];
  replay_mbt(SPEC, &runs, UserPanics::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn map_async_user_panic_rejects_broken_traces() {
  let mutants = [
    // What the stages did before the fix: the panic failed the stage and the decider was not asked.
    Mutant {
      name: "BugPanicSkipsDecider",
      run: "orderedCallStopTest",
      edits: &[("decided' = decided + 1", "decided' = decided"), ("if (stops) failWith", "if (true) failWith")],
      violates: ("panicIsDecidedOnce", "wake"),
      diverges: "orderedCallStopTest step 1 Push.decided: expected 0, got 1",
    },
    Mutant {
      name: "BugPanickedFutureKeepsItsPlace",
      run: "unorderedLatePanicTest",
      edits: &[(r#"supervise(id, marked(slots, id, "dropped")"#, r#"supervise(id, marked(slots, id, "pending")"#)],
      violates: ("panickedFutureIsReleased", "wake"),
      diverges: "unorderedLatePanicTest step 3 Wake.pulled: expected false, got true",
    },
    Mutant {
      name: "BugResumedStageDoesNotPull",
      run: "droppedElementFreesItsPlaceTest",
      edits: &[(
        "pulled' = (stillOpen and after.held.length() < PARALLELISM)",
        "pulled' = (stillOpen and after.held.length() == 0)",
      )],
      violates: ("freePlaceIsPulled", "push"),
      diverges: "droppedElementFreesItsPlaceTest step 2 Push.pulled: expected false, got true",
    },
    Mutant {
      name: "BugStopKeepsTheStage",
      run: "unorderedFutureStopTest",
      edits: &[("if (stops) failWith(message) else settle", "if (false) failWith(message) else settle")],
      violates: ("stopFailsTheStage", "wake"),
      diverges: r#"unorderedFutureStopTest step 1 Push.outcome: expected "running", got "future panicked""#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, UserPanics::default);
}
