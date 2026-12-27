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

//! Replays `specs/interface/scan_partitioned_user_panic_contract.qnt` over `ScanAsyncStage` and
//! `MapAsyncPartitionedStage` on `GraphInterpreter` (#2575).

use std::{
  collections::BTreeMap,
  future::Future,
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::{
  async_map::{
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    ScanAsyncStage,
  },
  kernel::{
    attributes::Attributes,
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    operators::FlowStage,
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/scan_partitioned_user_panic_contract.qnt";
/// A resumed panic that asks for no new element although it holds no place: the stage waits for ever.
const CALL_RESUMES_WITHOUT_PULL: (&str, &str) = (
  "else if (how == \"callPanics\") supervise(nextId, slots, open, \"call panicked\")",
  "else if (how == \"callPanics\") all { panics' = panics + 1, decided' = decided + 1, dropped' = dropped, if (stops) failWith(\"call panicked\") else all { slots' = slots, emitted' = emitted, outcome' = outcome, pulled' = false } }",
);
const FUTURE_RESUMES_WITHOUT_PULL: (&str, &str) = (
  "if (how == \"panics\") supervise(id, marked(slots, id, \"dropped\"), open, \"future panicked\")",
  "if (how == \"panics\") all { panics' = panics + 1, decided' = decided + 1, dropped' = dropped, if (stops) failWith(\"future panicked\") else all { slots' = drained(marked(slots, id, \"dropped\"), emitted).held, emitted' = drained(marked(slots, id, \"dropped\"), emitted).out, outcome' = outcome, pulled' = false } }",
);
const EVENT_LIMIT: usize = 1_000;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  emitted: Vec<i64>,
  decided: i64,
  pulled: bool,
  outcome: String,
}

type Shared = Arc<Mutex<Observation>>;

struct Element {
  id: i64,
  how: String,
}

#[derive(Default)]
struct Pending {
  outcome: Option<String>,
  waker: Option<Waker>,
}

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
      | other => panic!("polled again after {other}"),
    }
  }
}

struct OptUserFuture(UserFuture);

impl Future for OptUserFuture {
  type Output = Result<Option<i64>, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.0).poll(cx).map(|res| res.map(Some))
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

struct Graph {
  interpreter: GraphInterpreter,
  seen: Shared,
  futures: Arc<Mutex<BTreeMap<i64, Arc<Mutex<Pending>>>>>,
  next_id: i64,
}

impl Graph {
  fn new(mode: &str, stops: bool) -> Self {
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
    let stage = if mode == "scan" {
      let made = futures.clone();
      ScanAsyncStage::new(0_i64, move |_acc, Element { id, how }: Element| {
        assert!(how != "callPanics", "call panicked");
        let pending: Arc<Mutex<Pending>> = Arc::default();
        made.lock().expect("futures").insert(id, pending.clone());
        Ok(UserFuture { id, how, pending })
      })
      .with_supervision_decider(decider)
      .build_stage_logic(0, 1)
    } else {
      let made = futures.clone();
      let attrs = Attributes::supervision_strategy(decider);
      let env = MaterializationEnv::empty();
      MapAsyncPartitionedStage::new(
        2,
        PartitionOrder::Ordered,
        |elem: &Element| {
          assert!(elem.how != "partitionerPanics", "partitioner panicked");
          Ok(elem.id)
        },
        move |Element { id, how }: Element, _key| {
          assert!(how != "callPanics", "call panicked");
          let pending: Arc<Mutex<Pending>> = Arc::default();
          made.lock().expect("futures").insert(id, pending.clone());
          Ok(OptUserFuture(UserFuture { id, how, pending }))
        },
      )
      .unwrap()
      .create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env))
      .expect("partitioned logic")
      .0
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
      self.interpreter.run_async_inputs(16, EVENT_LIMIT);
    }
    assert!(!self.interpreter.is_suspended(), "the stage did not settle");
  }

  fn push(&mut self, how: String) {
    let id = self.next_id;
    self.next_id += 1;
    self.seen.lock().expect("observation").pulled = false;
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), Element { id, how }).expect("upstream pulled"))
      .expect("running upstream");
    self.settle();
  }

  fn wake(&mut self, id: i64, how: String) {
    let pending = self.futures.lock().expect("futures").remove(&id).expect("pending future");
    let waker = {
      let mut pending = pending.lock().expect("pending");
      pending.outcome = Some(how);
      pending.waker.take().expect("waker")
    };
    waker.wake();
    self.settle();
  }

  fn finish(&mut self) {
    self.seen.lock().expect("observation").pulled = false;
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("running upstream");
    self.settle();
  }

  fn observe(&self) -> Observation {
    self.seen.lock().expect("observation").clone()
  }
}

#[derive(Default)]
struct Replay(Option<Graph>);

impl ReplayDriver for Replay {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        let mode: String = pick(step, "mode");
        let stops: bool = pick(step, "stops");
        self.0 = Some(Graph::new(&mode, stops));
      },
      | "Push" => self.0.as_mut().expect("graph").push(pick(step, "how")),
      | "Wake" => self.0.as_mut().expect("graph").wake(pick(step, "id"), pick(step, "how")),
      | "Finish" => self.0.as_mut().expect("graph").finish(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("graph").observe())
  }
}

impl Driver for Replay {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Observation {
  fn from_driver(driver: &Replay) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scan_partitioned_user_panic_replays_all_runs() {
  let runs = [
    ("scanResumeCallAndFutureTest", 7),
    ("scanResumeCallTest", 2),
    ("partitionedResumeFuturesTest", 4),
    ("scanStopCallTest", 2),
    ("scanStopFutureTest", 3),
    ("partitionedResumeAllPanicsTest", 7),
    ("partitionedStopPartitionerTest", 2),
    ("partitionedStopFutureTest", 3),
  ];
  replay_mbt(SPEC, &runs, Replay::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scan_partitioned_user_panic_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugCallPanicNotDecided",
      run: "scanStopCallTest",
      edits: &[("else if (how == \"callPanics\") supervise(nextId, slots, open, \"call panicked\")", "else if (how == \"callPanics\") all { panics' = panics + 1, decided' = decided, dropped' = dropped, failWith(\"call panicked\") }")],
      violates: ("panicIsDecidedOnce", "push"),
      diverges: "scanStopCallTest step 1 Push.decided: expected 0, got 1",
    },
    Mutant {
      name: "BugPartitionerPanicNotDecided",
      run: "partitionedStopPartitionerTest",
      edits: &[("if (how == \"partitionerPanics\") supervise(nextId, slots, open, \"partitioner panicked\")", "if (how == \"partitionerPanics\") all { panics' = panics + 1, decided' = decided, dropped' = dropped, failWith(\"partitioner panicked\") }")],
      violates: ("panicIsDecidedOnce", "push"),
      diverges: "partitionedStopPartitionerTest step 1 Push.decided: expected 0, got 1",
    },
    Mutant {
      name: "BugFuturePanicNotDecided",
      run: "scanStopFutureTest",
      edits: &[("if (how == \"panics\") supervise(id, marked(slots, id, \"dropped\"), open, \"future panicked\")", "if (how == \"panics\") all { panics' = panics + 1, decided' = decided, dropped' = dropped, failWith(\"future panicked\") }")],
      violates: ("panicIsDecidedOnce", "wake"),
      diverges: "scanStopFutureTest step 2 Wake.decided: expected 0, got 1",
    },
    Mutant {
      name: "BugResumedCallPanicDoesNotPull",
      run: "scanResumeCallTest",
      edits: &[CALL_RESUMES_WITHOUT_PULL],
      violates: ("freePlaceIsPulled", "push"),
      diverges: "scanResumeCallTest step 1 Push.pulled: expected false, got true",
    },
    Mutant {
      name: "BugResumedFuturePanicDoesNotPull",
      run: "partitionedResumeFuturesTest",
      edits: &[FUTURE_RESUMES_WITHOUT_PULL],
      violates: ("freePlaceIsPulled", "wake"),
      diverges: "partitionedResumeFuturesTest step 3 Wake.pulled: expected false, got true",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Replay::default);
}
