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

//! Observe delivery order across a materialized island boundary.
//! The sender queues a marker on its next pull, before the interpreter flushes its outputs.
//! The public sink sees flattened elements. The companion replay in `island_input_boundary_test.rs`
//! checks `singleSends`, `batchSends` and the singleton batch mutant before normalization.

use std::{
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, bytes::byte_string::ByteString};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{NoMoreElementsNeededError, StreamError},
  graph_ops::{BidiFlow, ClosedGraph, GraphDsl, GraphStage},
  io::tls::{TlsClosing, TlsInbound, TlsStage},
  materializer::StreamMaterializer,
  shape::{BidiShape, FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
  traversal::NotUsed,
};
use fraktor_stream_port::tls::TlsEnginePort;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  actor_graph_interpreter_driver_mbt_test::start_pooled,
  boundary_stages::{command, Command, CommandedSink, Shared, MARK},
  io_tls_mbt_test::{EngineRecord, Harness, ScriptedEngine, Unwrap, CIPHER_SINK, IN, OUT, RECORD},
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt},
  resting_system::RestingSystem,
  test_time::TestTime,
};

const SPEC: &str = "specs/interface/unbatched_input_boundary_contract.qnt";
const CANCEL_RUN: (&str, usize) = ("unbatchedDeliversElementBeforeSameTurnCancelTest", 3);
const RUNS: &[(&str, usize)] = &[
  ("unbatchedSendsEveryElementImmediatelyTest", 3),
  CANCEL_RUN,
  ("batchedAccumulatesUntilFlushTest", 4),
  ("batchedSingleElementFlushesAsSingleTest", 3),
  ("unbatchedCompleteWithEmptyBufferTest", 3),
];
const MUTANTS: &[(&str, &str)] = &[
  ("bugUnbatchedBuffersElementTest", "step 1 BugUnbatchedBuffersElement.buffered: expected 1, got 0"),
  (
    "bugUnbatchedReordersCancelAheadOfElemTest",
    r#"step 2 BugUnbatchedReordersCancelAheadOfElem.cancelOrder: expected {"tag":"CancelBeforeElem"}, got {"tag":"ElemBeforeCancel"}"#,
  ),
];
const EVENTS: usize = 100;
const DEMAND: u32 = 4;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Mode {
  #[default]
  Batched,
  Unbatched,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Order {
  #[default]
  NoneSeen,
  ElemBeforeCancel,
  CancelBeforeElem,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  mode: Mode,
  demand: u32,
  buffered: usize,
  delivered: usize,
  cancel_order: Order,
  completed: bool,
}

#[derive(Clone)]
struct Burst {
  shared: Shared,
  remaining: u32,
  complete: bool,
}

impl OutHandler for Burst {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.remaining == 0 {
      command(&self.shared, Command::Mark);
      if self.complete {
        cx.complete(OUT);
      }
    } else {
      self.remaining -= 1;
      let mut crossing = self.shared.lock().unwrap();
      crossing.sent += 1;
      cx.push(OUT, crossing.sent).map_err(StreamError::from_protocol)?;
    }
    Ok(())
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
    ins: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_out_handler(0, Box::new(self.clone()));
    Ok((logic, NotUsed))
  }
}

// Replay each prefix in one fresh interpreter turn. Calling execute between two pushes
// would itself flush the batch and hide the distinction the contract observes.
fn observe_burst(mode: Mode, count: u32, flush: bool, complete: bool) -> Observation {
  let shared = Shared::default();
  let mut builder = GraphDsl::new();
  let source = builder.add(Burst { shared: shared.clone(), remaining: count, complete });
  let mut attrs = Attributes::async_boundary().and(&Attributes::input_buffer(1, DEMAND).unwrap());
  if mode == Mode::Unbatched {
    attrs = attrs.and(&Attributes::unbatched_input());
  }
  let sink = builder.add_with_attributes(CommandedSink { shared: shared.clone(), eager: true }, attrs);
  builder.connect(source, sink).unwrap();
  let graph = builder.build_closed().unwrap();
  let (mut islands, _) = graph.materialize_islands(&MaterializationEnv::empty()).unwrap();
  assert_eq!(islands.cross_island_edge_count(), 1);
  islands.init();
  islands.step_island(0, EVENTS, EVENTS);
  for _ in 0..EVENTS {
    islands.step_island(1, 1, EVENTS);
    if shared.lock().unwrap().delivered.last() == Some(&MARK) {
      break;
    }
  }
  assert_eq!(shared.lock().unwrap().delivered.last(), Some(&MARK), "the next pull");
  // One notification must suffice to drain the entire burst after the marker.
  if flush {
    islands.step_island(1, 1, EVENTS);
  }
  let (sent, delivered) = {
    let crossing = shared.lock().unwrap();
    (crossing.sent, crossing.delivered.len() - 1)
  };
  let completed = islands.is_completed();
  islands.finish();
  Observation {
    mode,
    demand: DEMAND - sent,
    buffered: sent as usize - delivered,
    delivered,
    completed,
    ..Observation::default()
  }
}

#[derive(Default)]
struct BoundaryDriver {
  seen: Observation,
  pushes: u32,
}

impl ReplayDriver for BoundaryDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        self.pushes = 0;
        self.seen = observe_burst(pick(step, "mode"), 0, false, false);
      },
      | "PushElem" | "BugUnbatchedBuffersElement" => {
        self.pushes += 1;
        self.seen = observe_burst(self.seen.mode, self.pushes, false, false);
      },
      | "Flush" | "Complete" => {
        self.seen = observe_burst(self.seen.mode, self.pushes, true, step.action_taken() == "Complete");
      },
      | "CrossPortCancel" | "BugUnbatchedReordersCancelAheadOfElem" => {
        self.seen.cancel_order = tls_cancel_order(self.seen.mode);
      },
      | "Idle" => {},
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen.clone())
  }
}

impl Driver for BoundaryDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<BoundaryDriver> for Observation {
  fn from_driver(driver: &BoundaryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "runs in the Quint job with live or cached traces"]
fn unbatched_input_boundary_replays() {
  replay_mbt(SPEC, RUNS, BoundaryDriver::default);
}

#[test]
fn unbatched_input_boundary_cached() {
  replay_cached_runs("unbatched_input_boundary_contract", RUNS, BoundaryDriver::default);
}

#[test]
#[ignore = "runs in the Quint job with live or cached traces"]
fn unbatched_input_boundary_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, BoundaryDriver::default);
}

const TRANSPORT_IN: InletId = InletId::new(1);
const TRANSPORT_OUT: OutletId = OutletId::new(1);

#[derive(Debug, PartialEq, Eq)]
enum Notice {
  Ready,
  Established,
  Record,
  Completed,
  Closed,
}

enum Signal {
  Handshake,
  SendAndCancel,
  EndTransport,
}

// One neighbour owns both ends of the user channel, so its push and cancellation
// enter the same TLS mailbox in one interpreter turn.
#[derive(Clone)]
struct Peer(Option<Sender<(Notice, ThreadId)>>);

impl Peer {
  fn notify(&self, event: Notice) {
    if let Some(tx) = &self.0 {
      tx.send((event, thread::current().id())).expect("the test is listening");
    }
  }
}

impl InHandler for Peer {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let record = cx.grab::<ByteString>(TRANSPORT_IN)?;
    assert_eq!(record.to_vec(), b"c");
    self.notify(Notice::Record);
    cx.pull(TRANSPORT_IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.notify(Notice::Completed);
    cx.complete_stage();
    Ok(())
  }
}

impl OutHandler for Peer {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.notify(Notice::Ready);
    self.0 = None;
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    // A cancellation on the user channel must not close the transport before its final record.
    Ok(())
  }
}

/// The user inlet, which is cancelled before anything arrives.
struct UserInlet;

impl InHandler for UserInlet {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    // The end of the user channel must not close the transport before its final record.
    Ok(())
  }
}

impl GraphStage for Peer {
  type Mat = AsyncCallback<Signal>;
  type Shape = BidiShape<TlsInbound, ByteString, ByteString, ByteString>;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      FlowShape::new(Inlet::new(stage, 1), Outlet::new(stage, 1)),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    outs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_handler(0, Box::new(UserInlet));
    logic.set_in_handler(1, Box::new(self.clone()));
    logic.set_out_handler(0, Box::new(self.clone()));
    logic.set_out_handler(1, Box::new(self.clone()));
    logic.set_pre_start(|cx| cx.pull(TRANSPORT_IN).map_err(StreamError::from_protocol));
    let peer = self.clone();
    logic.set_post_stop(move || peer.notify(Notice::Closed));
    let signal = logic.async_callback(|cx, signal| {
      match signal {
        | Signal::Handshake => cx
          .push(TRANSPORT_OUT, ByteString::from_array(&RECORD, 0, RECORD.len()))
          .map_err(StreamError::from_protocol)?,
        | Signal::SendAndCancel => {
          cx.push(OUT, ByteString::from_array(b"payload", 0, 7)).map_err(StreamError::from_protocol)?;
          cx.cancel(IN, None);
        },
        | Signal::EndTransport => cx.complete(TRANSPORT_OUT),
      }
      Ok(())
    });
    Ok((logic, signal))
  }
}

fn tls_graph(mode: Mode, record: Arc<Mutex<EngineRecord>>, peer: Peer) -> ClosedGraph<AsyncCallback<Signal>> {
  let stage = TlsStage::new(TlsClosing::EagerClose, move || {
    Ok(Box::new(ScriptedEngine { record: record.clone() }) as Box<dyn TlsEnginePort>)
  });
  let verifier = peer.clone();
  let tls = BidiFlow::from_stage(stage.with_verify_session(move |_| {
    verifier.notify(Notice::Established);
    Ok(())
  }));
  let mut builder = GraphDsl::new();
  let tls = match mode {
    | Mode::Unbatched => tls,
    | Mode::Batched => {
      tls.with_attributes(Attributes::async_boundary().and(&Attributes::input_buffer(16, 64).unwrap()))
    },
  };
  let (peer, signal) = builder.add_mat(peer);
  let (stage, value) = tls.add_to(&mut builder).unwrap();
  builder.discard(value).unwrap();
  builder.connect(peer.top().outlet(), stage.top().inlet()).unwrap();
  builder.connect(stage.bottom().outlet(), peer.top().inlet()).unwrap();
  builder.connect(peer.bottom().outlet(), stage.bottom().inlet()).unwrap();
  builder.connect(stage.top().outlet(), peer.bottom().inlet()).unwrap();
  let graph = builder.build(signal).unwrap();
  assert_eq!(graph.cross_island_edge_count(), 4);
  graph
}

fn tls_cancel_order(mode: Mode) -> Order {
  let engine = Arc::new(Mutex::new(EngineRecord::default()));
  let graph = tls_graph(mode, engine.clone(), Peer(None));
  let mut system = RestingSystem::on_this_thread();
  let signal = system.materializer.materialize_graph(&graph).unwrap();
  system.rest();
  engine.lock().unwrap().next_unwrap = Some(Unwrap::Finished);
  signal.invoke(Signal::Handshake);
  system.rest();
  signal.invoke(Signal::SendAndCancel);
  system.rest();
  let seen = engine.lock().unwrap();
  observed_order(&seen)
}

fn observed_order(seen: &EngineRecord) -> Order {
  assert_eq!(seen.close_outbound_calls, 1, "the cancellation must reach the TLS stage");
  match (seen.plaintext_wraps, seen.plaintext_after_close) {
    | (1, false) => Order::ElemBeforeCancel,
    | (0, _) | (_, true) => Order::CancelBeforeElem,
    | _ => panic!("duplicate plaintext"),
  }
}

#[test]
fn replacing_the_tls_attributes_without_the_marker_allows_cancellation_to_overtake_plaintext() {
  assert_eq!(tls_cancel_order(Mode::Batched), Order::CancelBeforeElem);
}

#[test]
fn transport_failure_reaching_the_output_first_preserves_the_reset() {
  let mut tls = Harness::established(TlsClosing::IgnoreComplete);
  let reset = StreamError::from_message("connection reset");
  tls.on_probe(CIPHER_SINK, |cx| cx.cancel(IN, Some(reset.clone())));
  tls.rest();
  let plain = tls.plain.lock().unwrap();
  assert!(plain.failure.as_ref().is_some_and(|error| error.same_instance(&reset)));
  assert!(!plain.completed);
}

#[test]
fn a_normal_transport_cancel_still_reports_truncation() {
  let mut tls = Harness::established(TlsClosing::IgnoreComplete);
  tls.on_probe(CIPHER_SINK, |cx| cx.cancel(IN, Some(StreamError::from_error(NoMoreElementsNeededError))));
  tls.rest();
  let plain = tls.plain.lock().unwrap();
  assert_eq!(plain.plaintext, [TlsInbound::SessionTruncated]);
  assert!(plain.completed);
}

const WAIT: Duration = Duration::from_secs(5);

struct ThreadedTls {
  system: ActorSystem,
  materializer: StreamMaterializer,
  engine: Arc<Mutex<EngineRecord>>,
  signal: AsyncCallback<Signal>,
  notices: Receiver<(Notice, ThreadId)>,
}

impl ThreadedTls {
  fn start() -> Self {
    let (system, supervisor) = start_pooled("UnbatchedTls");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let engine = Arc::new(Mutex::new(EngineRecord::default()));
    let (tx, notices) = mpsc::channel();
    let graph = tls_graph(Mode::Unbatched, engine.clone(), Peer(Some(tx)));
    let signal = materializer.materialize_graph(&graph).unwrap();
    let tls = Self { system, materializer, engine, signal, notices };
    // Wait for prefetch on both outlets before offering either input.
    tls.expect(Notice::Ready);
    tls.expect(Notice::Ready);
    tls.engine.lock().unwrap().next_unwrap = Some(Unwrap::Finished);
    tls.signal.invoke(Signal::Handshake);
    tls.expect(Notice::Established);
    tls
  }

  fn expect(&self, expected: Notice) {
    let (notice, worker) = self
      .notices
      .recv_timeout(TestTime::dilated(WAIT))
      .unwrap_or_else(|error| panic!("waiting for {expected:?}: {error}"));
    assert_ne!(worker, thread::current().id(), "the dispatcher must deliver {notice:?}");
    assert_eq!(notice, expected);
  }

  fn finish(self) -> Order {
    self.expect(Notice::Record);
    self.signal.invoke(Signal::EndTransport);
    self.expect(Notice::Completed);
    self.expect(Notice::Closed);
    self.materializer.shutdown();
    self.system.terminate().try_await_result(TestTime::dilated(WAIT)).expect("system termination");
    let seen = self.engine.lock().unwrap();
    assert_eq!(seen.close_wraps, 1);
    assert!(seen.outbound_done);
    observed_order(&seen)
  }
}

#[derive(Default)]
struct ThreadedDriver {
  tls: Option<ThreadedTls>,
  order: Order,
}

impl ReplayDriver for ThreadedDriver {
  type State = Order;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "cancelOrder"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        assert_eq!(pick::<Mode>(step, "mode"), Mode::Unbatched);
        self.tls = Some(ThreadedTls::start());
      },
      | "PushElem" => {
        let tls = self.tls.as_ref().unwrap();
        tls.signal.invoke(Signal::SendAndCancel);
        tls.expect(Notice::Record);
        assert_eq!(tls.engine.lock().unwrap().plaintext_wraps, 1);
      },
      | "CrossPortCancel" => self.order = self.tls.take().unwrap().finish(),
      | other => panic!("unexpected cancellation action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Order> {
    Ok(self.order)
  }
}

impl Driver for ThreadedDriver {
  type State = Order;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ThreadedDriver> for Order {
  fn from_driver(driver: &ThreadedDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "runs in the Quint job with live or cached traces"]
fn unbatched_input_boundary_replays_on_threads() {
  replay_mbt(SPEC, &[CANCEL_RUN], ThreadedDriver::default);
}
