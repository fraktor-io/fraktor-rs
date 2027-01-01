// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Compare each ActorFlow and partitioned witness with the materialized graph.
extern crate fraktor_actor;
use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex, Weak},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::{
  actor::ClassicActorSystemProvider,
  pattern::{ErrorMessage, StatusReply},
  routing::TimeoutError,
  timing::timeout::Timeout,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_stream_kernel::kernel::{
  async_map::map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
  attributes::{Attributes, SupervisionStrategyAttribute},
  error::{StreamError, WatchedActorTerminatedError},
  graph_ops::{GraphDsl, GraphFlow, GraphStage},
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::GraphSourceProbe;
use fraktor_stream_testkit::testkit::graph::InterpreterTestEvent;
use fraktor_stream_testkit::testkit::TestPromise;
use fraktor_stream_typed_kernel::actor_flow::ActorFlow;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

type Pair = (usize, usize);
type Element = (usize, Arc<usize>);
type Flow = GraphFlow<Element, Element, NotUsed>;
type Reply = ActorRef<StatusReply<usize>>;
type Gate = TestPromise<Option<usize>>;
fn dilated(d: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(d)
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  parallelism: i32,
  ordering_mode: String,
  supervision_mode: String,
  next_req_id: usize,
  s1_id: usize,
  s2_id: usize,
  s1_state: String,
  s2_state: String,
  stream_state: String,
  upstream_closed: bool,
  emitted_count: usize,
  first_emitted_id: usize,
  first_emitted_ctx: usize,
  second_emitted_id: usize,
  second_emitted_ctx: usize,
  third_emitted_id: usize,
  third_emitted_ctx: usize,
  last_error_kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Observed {
  started: Vec<usize>,
  outputs: [Pair; 3],
  count: usize,
  phase: &'static str,
  error: &'static str,
}

impl Observed {
  fn new() -> Self {
    Self { started: vec![], outputs: [(0, 0); 3], count: 0, phase: "running", error: "none" }
  }

  fn matches(&self, row: &Row) -> bool {
    let outputs = [
      (row.first_emitted_id, row.first_emitted_ctx),
      (row.second_emitted_id, row.second_emitted_ctx),
      (row.third_emitted_id, row.third_emitted_ctx),
    ];
    let queued = if row.s1_state == "queued" {
      row.s1_id
    } else if row.s2_state == "queued" {
      row.s2_id
    } else {
      0
    };
    let started: Vec<_> = (1..row.next_req_id).filter(|id| *id != queued).collect();
    // The partitioned stage starts the next same-key future in the emitting handler.
    let starts_match = if row.action == "emitSlot1" && queued != 0 {
      self.started == (1..row.next_req_id).collect::<Vec<_>>()
    } else {
      self.started == started
    };
    starts_match
      && self.outputs == outputs
      && self.count == row.emitted_count
      && self.phase == row.stream_state
      && self.error == row.last_error_kind
  }
}

#[derive(Clone)]
struct Sink(Arc<Mutex<Observed>>);
impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (id, context) = cx.grab::<Element>(InletId::new(0))?;
    let mut log = self.0.lock().unwrap();
    let n = log.count;
    log.outputs[n] = (id, *context);
    log.count += 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().phase = "completed";
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, e: StreamError) -> Result<(), StreamError> {
    let (phase, kind) = if e.downcast_ref::<TimeoutError>().is_some() {
      ("failed_timeout", "TimeoutException")
    } else if let Some(err) = e.downcast_ref::<WatchedActorTerminatedError>() {
      assert_eq!(err.watching_stage_name(), "ask()");
      ("failed_terminated", "WatchedActorTerminatedException")
    } else if e.downcast_ref::<ErrorMessage>().is_some() {
      assert_eq!(e.to_string(), "rejected");
      ("failed_status_error", "StatusReplyError")
    } else {
      panic!("unexpected failure {e:?}")
    };
    let mut log = self.0.lock().unwrap();
    log.phase = phase;
    log.error = kind;
    Ok(())
  }
}
impl GraphStage for Sink {
  type Mat = NotUsed;
  type Shape = Inlet<Element>;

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
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}

#[derive(Clone)]
struct Ask(usize, Reply);
enum Driver {
  Actor { target: ActorRef<Ask>, addresses: Arc<Mutex<BTreeMap<usize, Reply>>> },
  Partitioned(Vec<Gate>),
}

impl Driver {
  fn actor(kit: &ActorTestKit, log: Sink, init: &Row, timeout: Duration) -> (Self, Flow) {
    let addresses = Arc::new(Mutex::new(BTreeMap::new()));
    let inbox = addresses.clone();
    let target = kit.spawn(Behaviors::receive_message(move |Ask(id, to): Ask| {
      assert!(inbox.lock().unwrap().insert(id, to).is_none());
      log.0.lock().unwrap().started.push(id);
      Behaviors::same()
    }));
    let flow =
      ActorFlow::ask_with_status_and_context(init.parallelism, &target, Timeout::new(dilated(timeout)), Ask).unwrap();
    (Self::Actor { target, addresses }, flow)
  }

  fn partitioned(log: Sink, init: &Row, order: PartitionOrder) -> (Self, Flow) {
    let gates: Vec<Gate> = (0..3).map(|_| Gate::new()).collect();
    let work = gates.clone();
    let stage = MapAsyncPartitionedStage::new(
      init.parallelism,
      order,
      |p: &Element| Ok(p.0 == 2),
      move |(id, ctx), _| {
        log.0.lock().unwrap().started.push(id);
        let future = work[id - 1].future();
        Ok(async move { future.await.map(|value| value.map(|answer| (answer, ctx))) })
      },
    )
    .unwrap();
    (Self::Partitioned(gates), GraphFlow::from_flow_stage(stage))
  }

  fn answer(&self, id: usize, error: bool) {
    match self {
      | Self::Actor { addresses, .. } => {
        let to = addresses.lock().unwrap()[&id].clone();
        to.tell(if error { StatusReply::error_message("rejected") } else { StatusReply::success(id) });
      },
      | Self::Partitioned(gates) => gates[id - 1].success(Some(id)),
    }
  }
}

struct Run {
  kit: ActorTestKit,
  sup: StreamSupervisor,
  driver: Driver,
  i: GraphInterpreter,
  sink: usize,
  log: Sink,
  upstream: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  contexts: Vec<Weak<usize>>,
}

impl Run {
  fn new(rows: &[Row]) -> Self {
    let kit = ActorTestKit::new("TypedFlowReplay");
    let sup = StreamSupervisor::start(kit.system().classic_system()).unwrap();
    let log = Sink(Arc::new(Mutex::new(Observed::new())));
    let init = &rows[0];
    let timeout = if rows.iter().any(|r| r.action.ends_with("TimeoutFailure")) {
      Duration::from_millis(100)
    } else {
      Duration::from_secs(5)
    };
    let (driver, flow) = match init.ordering_mode.as_str() {
      | "actor_flow" => Driver::actor(&kit, log.clone(), init, timeout),
      | "partitioned_ordered" => Driver::partitioned(log.clone(), init, PartitionOrder::Ordered),
      | "partitioned_unordered" => Driver::partitioned(log.clone(), init, PartitionOrder::Unordered),
      | mode => panic!("unexpected mode {mode}"),
    };
    let mut b = GraphDsl::new();
    let upstream = Arc::default();
    let source = b.add(GraphSourceProbe::new("up", Arc::clone(&upstream)));
    let (shape, mat) = flow.add_to(&mut b).unwrap();
    let sink = b.add(log.clone());
    b.connect(source, shape.inlet()).unwrap();
    b.connect(shape.outlet(), sink).unwrap();
    let mut graph = b.build(mat).unwrap();
    if init.supervision_mode == "resume" {
      let record = log.clone();
      let decider = SupervisionDecider::new(move |e| {
        assert!(e.downcast_ref::<TimeoutError>().is_some());
        record.0.lock().unwrap().error = "TimeoutException";
        SupervisionDecider::resuming().decide(e)
      });
      graph = graph.with_attributes(Attributes::from_attribute(SupervisionStrategyAttribute::new(decider)));
    }
    let (i, _) = graph.materialize(&MaterializationEnv::empty().with_supervisor(sup.clone())).unwrap();
    let mut i = i.with_supervisor(sup.clone()).with_chase_limit(0);
    i.init();
    let mut run = Self { kit, sup, driver, i, sink: sink.stage(), log, upstream, contexts: Vec::new() };
    run.pull();
    run.i.execute(1000);
    run
  }

  fn pull(&mut self) {
    self.i.with_stage_context(self.sink, |cx| cx.pull(InletId::new(0)).unwrap()).unwrap();
  }

  fn available(&mut self) -> Option<bool> {
    self.i.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0)))
  }

  fn pump(&mut self) {
    loop {
      self.sup.system().run_until_idle();
      let asyncs = self.i.run_async_inputs(100, 1000);
      if self.i.execute(1000) == 0 && asyncs == 0 {
        break;
      }
    }
  }

  fn push(&mut self, id: usize) {
    self.i.execute(1000);
    let context = Arc::new(id);
    self.contexts.push(Arc::downgrade(&context));
    self.i.with_stage_context(0, |cx| cx.push(OutletId::new(0), (id, context)).unwrap()).unwrap();
    self.pump();
  }

  fn reply(&mut self, id: usize, error: bool) {
    let queued = self.i.async_inputs().len();
    self.driver.answer(id, error);
    self.sup.system().run_until_idle();
    assert_eq!(self.i.async_inputs().len(), queued + 1);
  }

  fn timeout(&mut self, waiting: usize) {
    let deadline = Instant::now() + dilated(Duration::from_secs(4));
    while self.i.async_inputs().len() < waiting {
      self.sup.system().run_until_idle();
      assert!(Instant::now() < deadline, "ask deadline did not wake the stage");
      thread::yield_now();
    }
  }

  fn emit(&mut self) {
    let n = self.log.0.lock().unwrap().count;
    if n > 0 {
      self.pull();
    }
    self.i.run_async_inputs(100, 0);
    while self.log.0.lock().unwrap().count == n {
      assert!(self.i.execute(1) > 0, "no output for emission {}", n + 1);
    }
  }

  fn terminate(&mut self) {
    let Driver::Actor { target, .. } = &self.driver else { panic!("no actor") };
    self.kit.stop(target);
    self.pump();
  }

  fn expire_second(&mut self) {
    // Both asks share one timeout. Queue the head's wake before the second deadline fires.
    self.reply(1, false);
    self.timeout(2);
    assert_eq!(self.i.run_async_inputs(2, 0), 2);
  }

  fn cancel(&mut self) {
    self.i.with_stage_context(self.sink, |cx| cx.cancel_stage(None)).unwrap();
    self.pump();
    assert!(self.i.is_completed());
    assert!(matches!(self.upstream.lock().unwrap().last(), Some(InterpreterTestEvent::Cancel(_, _))));
    let mut observed = self.log.0.lock().unwrap();
    assert_eq!(observed.phase, "running");
    observed.phase = "cancelled";
  }

  fn lifecycle(&mut self, action: &str) {
    match action {
      | "slot1TimeoutFailure" => {
        self.timeout(1);
        self.pump();
      },
      | "slot2TimeoutFailure" => self.expire_second(),
      | "drainHeadTimedOutSlot2" => {
        self.pump();
        assert_eq!(self.available(), Some(true));
      },
      | "superviseHeadStatusErrorSlot2" => {
        self.pull();
        self.pump();
      },
      | "startQueuedSlot2" => {
        self.pump();
      },
      | "targetActorTerminates" | "bugIgnoreTargetTermination" => self.terminate(),
      | "receiveUpstreamComplete" => {
        self.i.with_stage_context(0, |cx| cx.complete_stage()).unwrap();
        self.pump();
      },
      | "completeAfterDrain" => self.pump(),
      | "downstreamCancel" => self.cancel(),
      | other => panic!("unmapped action {other}"),
    }
  }

  fn step(&mut self, row: &Row) {
    match row.action.as_str() {
      | init if init.starts_with("initWith(") => assert_eq!(self.available(), Some(true)),
      | "dispatchSlot1" => self.push(row.s1_id),
      | "dispatchSlot2" => self.push(row.s2_id),
      | "enterReplyCallbackSlot1(1)" if row.supervision_mode == "resume" => {
        assert_eq!(self.log.0.lock().unwrap().error, "TimeoutException");
      },
      | "enterReplyCallbackSlot1(1)" | "deferReentrantReplySlot2(1)" => self.reply(1, false),
      | "enterReplyCallbackSlot1(2)" | "deferReentrantReplySlot2(2)" | "replySlot2(2)" => self.reply(2, false),
      | "enterReplyCallbackSlot1(3)" | "replySlot2(3)" => self.reply(3, false),
      | "receiveStatusErrorSlot2" => {
        self.reply(2, true);
        self.pump();
      },
      | "exitReplyCallback" => {
        self.i.run_async_inputs(100, 0);
      },
      | "emitSlot1" | "emitSlot2" | "bugOmitFirstEmittedId" => self.emit(),
      | "ignoreStaleReply(1)" | "bugReentrantDoubleComplete" => {
        self.driver.answer(1, false);
        self.pump();
      },
      | "ignoreStaleReply(2)" | "bugEmitAfterCancelOrStop" => {
        self.driver.answer(2, false);
        self.pump();
      },
      | "bugExceedParallelism" => {
        if self.available() == Some(true) {
          self.push(2);
        }
      },
      | "bugSwapContextOrPartitionOrder" => self.pump(),
      | action => self.lifecycle(action),
    }
    if row.stream_state != "running" {
      assert!(self.i.is_completed(), "live graph after {}", row.action);
    }
    if self.i.is_completed() {
      assert!(self.contexts.iter().all(|ctx| ctx.upgrade().is_none()), "retained context after {}", row.action);
    }
    if row.action.starts_with("dispatchSlot") && row.s1_state != "empty" && row.s2_state != "empty" {
      assert_eq!(self.available(), Some(false), "unexpected upstream demand");
    }
    if row.upstream_closed {
      assert_eq!(self.available(), None);
    }
  }
}

fn replay(rows: &[Row]) -> Option<(usize, String, Observed)> {
  let mut run = Run::new(rows);
  let mut difference = None;
  for (index, row) in rows.iter().enumerate() {
    run.step(row);
    let actual = run.log.0.lock().unwrap().clone();
    if !actual.matches(row) {
      difference = Some((index, row.action.clone(), actual));
      break;
    }
  }
  run.kit.shutdown_test_kit();
  difference
}

#[test]
fn replay_actor_flow() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_actor_flow_traces.json")).unwrap();
  assert_eq!(traces.len(), 11);
  for (name, rows) in traces {
    assert_eq!(replay(&rows), None, "{name}");
  }
}

#[test]
fn reject_actor_flow_mutants() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_actor_flow_bug_runs_traces.json")).unwrap();
  assert_eq!(traces.len(), 6);
  for (name, rows) in traces {
    let (index, action, observed) = replay(&rows).expect("mutant must diverge");
    assert_eq!(index, rows.len() - 1, "{name} {observed:?}");
    assert_eq!(action, name.strip_suffix("Test").unwrap());
    match action.as_str() {
      | "bugExceedParallelism" => assert_eq!(observed.started, [1]),
      | "bugIgnoreTargetTermination" => assert_eq!(observed.error, "WatchedActorTerminatedException"),
      | "bugOmitFirstEmittedId" => assert_eq!(observed.outputs[0], (1, 1)),
      | "bugSwapContextOrPartitionOrder" => assert_eq!(observed.count, 0),
      | "bugReentrantDoubleComplete" => assert_eq!(observed.count, 1),
      | "bugEmitAfterCancelOrStop" => assert_eq!((observed.phase, observed.outputs[2]), ("cancelled", (0, 0))),
      | other => panic!("unknown mutant {other}"),
    }
  }
}
