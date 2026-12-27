// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Demand-driven probes around a GraphInterpreter hosted by an actor on a threaded system.

use std::{
  cell::Cell,
  marker::PhantomData,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_remote_kernel::kernel::{
  artery::control_stages::{
    handles::ControlMessageSubject, DeliveryContext, DeliveryInput, InboundControlJunctionStage,
    SystemMessageDeliveryStage,
  },
  control_junction::JunctionMessage,
  handshake::OutboundItem,
  system_message::{delivery::DeliveryItem, SystemMessageEnvelope, SystemMessageReply},
};
use fraktor_remote_kernel_domain::{
  association_state::AssociationIncarnation,
  system_message::{ReplyKind, SeqNo},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{sink::SinkCompletion, FlowStage, TypedFlowStage},
  shape::{InletId, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{Keep, NotUsed},
};

use super::{test_node::TestNode, test_time::TestTime};

pub fn recv<T>(rx: &Receiver<T>) -> T {
  rx.recv_timeout(TestTime::dilated(Duration::from_secs(5))).expect("interpreter signal")
}

pub fn wait<T>(mut f: impl FnMut() -> Option<T>) -> T {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
  loop {
    if let Some(value) = f() {
      return value;
    }
    assert!(Instant::now() < deadline, "interpreter did not complete");
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
}

struct Input<T>(PhantomData<fn(T)>);
struct Demand(Sender<()>);

impl OutHandler for Demand {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.send(()).map_err(|_| StreamError::from_message("probe closed"))
  }
}

impl<T: Send + 'static> GraphStage for Input<T> {
  type Mat = (AsyncCallback<Option<T>>, Receiver<()>);
  type Shape = Outlet<T>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Outlet<T> {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    outputs: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![], outputs);
    let (tx, rx) = mpsc::channel();
    logic.set_out_handler(0, Box::new(Demand(tx)));
    let input = logic.async_callback(|cx, item: Option<T>| {
      if let Some(value) = item {
        cx.push(OutletId::new(0), value).map_err(StreamError::from_protocol)?;
      } else {
        cx.complete_stage();
      }
      Ok(())
    });
    Ok((logic, (input, rx)))
  }
}

/// Asks for an element only when the test says so, and reports what it gets.
pub struct Valve<T> {
  output: Sender<T>,
  handle: Sender<AsyncCallback<()>>,
}

struct ValveIn<T>(Sender<T>);
struct ValveOut;

impl<T: Send + 'static> InHandler for ValveIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<T>(InletId::new(0))?;
    self.0.send(item).map_err(|_| StreamError::from_message("probe closed"))
  }
}

impl OutHandler for ValveOut {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl<T: Send + 'static> FlowStage for Valve<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![input], vec![output]);
    logic.set_in_handler(0, Box::new(ValveIn(self.output.clone())));
    logic.set_out_handler(0, Box::new(ValveOut));
    let ask = logic.async_callback(|cx, ()| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    self.handle.send(ask).map_err(|_| StreamError::from_message("probe closed"))?;
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for Valve<T> {
  type In = T;
  type Out = ();
}

pub struct Host {
  pub node: TestNode,
  mat: StreamMaterializer,
}

impl Host {
  pub fn new(threaded: bool) -> Self {
    let mut node = if threaded { TestNode::threaded("control-stages") } else { TestNode::driven("control-stages") };
    let supervisor = StreamSupervisor::start(&node.system).unwrap();
    let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
    if !threaded {
      node.advance(Duration::ZERO);
    }
    Self { node, mat }
  }

  /// Runs a driven system until nothing is left to do now.
  pub fn settle(&mut self) {
    self.node.advance(Duration::ZERO);
  }

  /// Runs `stage` in front of a [`Valve`], and returns the callback that asks for one element.
  pub fn run_valve<S: TypedFlowStage>(&self, stage: S) -> Valved<S>
  where
    S::In: Send + 'static,
    S::Out: Send + 'static,
  {
    let ((tx, output), (handle, handles)) = (mpsc::channel(), mpsc::channel());
    let probe = Flow::from_graph(GraphFlow::from_flow_stage(Valve { output: tx, handle }));
    let run = self.run_via(stage, probe, output);
    (run, recv(&handles))
  }

  pub fn run<S: TypedFlowStage>(&self, stage: S) -> Run<S::In, S::Out, S::Mat>
  where
    S::In: Send + 'static,
    S::Out: Send + 'static,
  {
    let (tx, output) = mpsc::channel();
    self.run_via(stage, Flow::from_function(move |v| drop(tx.send(v))), output)
  }

  /// Runs `stage` in front of `probe`, which reports what it gets to `output`.
  fn run_via<S: TypedFlowStage>(
    &self,
    stage: S,
    probe: Flow<S::Out, (), NotUsed>,
    output: Receiver<S::Out>,
  ) -> Run<S::In, S::Out, S::Mat>
  where
    S::In: Send + 'static,
    S::Out: Send + 'static,
  {
    let source = Source::from_graph(GraphFragment::from_stage(Input::<S::In>(PhantomData)));
    let flow = Flow::from_graph(GraphFlow::from_flow_stage(stage));
    let (((input, demand), mat), end) =
      source.via_mat(flow, Keep::both).via(probe).to_mat(Sink::ignore(), Keep::both).run(&self.mat).unwrap();
    Run { input, demand, pulled: Cell::new(false), mat, output, end }
  }
}

impl Drop for Host {
  fn drop(&mut self) {
    self.mat.shutdown();
    self.node.system.terminate();
  }
}

/// A run of `S` whose probe asks for one element each time the callback is invoked.
pub type Valved<S> =
  (Run<<S as TypedFlowStage>::In, <S as TypedFlowStage>::Out, <S as FlowStage>::Mat>, AsyncCallback<()>);

pub struct Run<I, O, M> {
  input: AsyncCallback<Option<I>>,
  demand: Receiver<()>,
  pulled: Cell<bool>,
  pub mat: M,
  pub output: Receiver<O>,
  pub end: SinkCompletion,
}

impl<I: Send + 'static, O, M> Run<I, O, M> {
  pub fn await_pull(&self) {
    if !self.pulled.replace(true) {
      recv(&self.demand);
    }
  }

  pub fn send(&self, value: I) {
    self.await_pull();
    self.pulled.set(false);
    self.input.invoke(Some(value));
  }

  pub fn next(&self) -> O {
    recv(&self.output)
  }

  pub fn finish(&self) {
    self.input.invoke(None);
  }

  pub fn completed(&self) {
    wait(|| self.end.value()).unwrap();
  }
}

/// Message `n` with its own number, as the acker gets it.
pub fn msg(n: u64) -> DeliveryItem<u64> {
  numbered(n, n)
}

pub fn numbered(seq_no: u64, payload: u64) -> DeliveryItem<u64> {
  DeliveryItem::Sequenced(SystemMessageEnvelope::new(SeqNo::new(seq_no), payload))
}

pub fn reply(kind: ReplyKind, uid: u64, n: u64) -> SystemMessageReply {
  SystemMessageReply::new(kind, uid, SeqNo::new(n))
}

/// What a delivery stage reported to its association.
#[derive(Debug, PartialEq, Eq)]
pub enum Report {
  DeadLetter(u64),
  Quarantined,
}

/// The association of a delivery stage. Its first peer has the UID 9.
#[derive(Clone)]
pub struct TestAssociation {
  state: Arc<Mutex<AssociationIncarnation>>,
  reports: Sender<Report>,
}

impl TestAssociation {
  pub fn new() -> (Self, Receiver<Report>) {
    let (reports, rx) = mpsc::channel();
    let association = Self { state: Arc::new(Mutex::new(AssociationIncarnation::new())), reports };
    association.handshake(9);
    (association, rx)
  }

  /// Completes a handshake with the peer `uid`. Another UID starts a new incarnation.
  pub fn handshake(&self, uid: u64) {
    let mut state = self.state.lock().unwrap();
    *state = state.complete_handshake(uid).0;
  }
}

impl DeliveryContext<u64> for TestAssociation {
  fn association(&self) -> AssociationIncarnation {
    *self.state.lock().unwrap()
  }

  fn quarantine(&self, _: &str) {
    drop(self.reports.send(Report::Quarantined));
  }

  fn dead_letter(&self, message: u64) {
    drop(self.reports.send(Report::DeadLetter(message)));
  }
}

pub type Inbound =
  Run<JunctionMessage<SystemMessageReply>, SystemMessageReply, ControlMessageSubject<SystemMessageReply>>;
pub type Delivery = Run<OutboundItem<DeliveryInput<u64>>, OutboundItem<DeliveryItem<u64>>, NotUsed>;

impl Delivery {
  /// Sends a message that needs an acknowledgement.
  pub fn system(&self, n: u64) {
    self.send(OutboundItem::User(DeliveryInput::System(n)));
  }

  /// The next element, which is not a handshake request.
  pub fn item(&self) -> DeliveryItem<u64> {
    match self.next() {
      | OutboundItem::User(item) => item,
      | OutboundItem::HandshakeReq(request) => panic!("unexpected {request:?}"),
    }
  }
}

pub const RESEND: Duration = Duration::from_millis(100);

/// A delivery stage of `association` that resends after [`RESEND`].
pub fn delivery_stage(
  capacity: u64,
  give_up: Duration,
  subject: ControlMessageSubject<SystemMessageReply>,
  association: &TestAssociation,
) -> SystemMessageDeliveryStage<u64> {
  let context = Arc::new(association.clone());
  SystemMessageDeliveryStage::new(capacity, TestTime::dilated(RESEND), TestTime::dilated(give_up), subject, context)
}

pub fn delivery(host: &Host, capacity: u64) -> (Inbound, Delivery, Receiver<Report>) {
  let control = host.run(InboundControlJunctionStage::new());
  let (association, reports) = TestAssociation::new();
  let run = host.run(delivery_stage(capacity, Duration::from_secs(5), control.mat.clone(), &association));
  (control, run, reports)
}
