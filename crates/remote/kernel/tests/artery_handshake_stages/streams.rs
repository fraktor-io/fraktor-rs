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

//! Interpreters for the outbound lanes and the two inbound paths of one peer.

use crate::support::TestNode;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_actor_port::Clock;
use fraktor_remote_kernel::kernel::{
  artery::handshake_stages::{
    FlushReplierStage, HandshakeEnvelope, HandshakeEvents, HandshakePeer, InboundHandshakeStage,
    InboundQuarantineCheckStage, OutboundHandshakeStage, TerminationHintReplierStage,
  },
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::{AssociationState, HandshakeSettings, OutboundItem},
  serialization::artery::{ActorSystemTerminatingAck, FlushAck, Quarantined},
};
use fraktor_stream_kernel::kernel::{
  async_time::{SharedClock, StageTimerRegistry},
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
pub const UNIT: Duration = Duration::from_secs(1);

pub fn local() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 25520), 1)
}
pub fn remote() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "peer", "127.0.0.1", 25521), 2)
}

#[derive(Default, Clone, Debug)]
pub struct Seen {
  pub requests: usize,
  pub pulled: bool,
  pub data: Vec<u32>,
  pub inbound: usize,
  pub unknown: usize,
  pub missing: usize,
  pub harmless: usize,
  pub responses: usize,
  pub notices: usize,
  pub flush: Vec<i32>,
  pub hints: usize,
  pub error: Option<String>,
  pub shutdown: bool,
}

#[derive(Clone, Default)]
pub struct Probe(pub Arc<Mutex<Seen>>);

impl Probe {
  pub fn seen(&self) -> Seen {
    self.0.lock().unwrap().clone()
  }
  pub fn peer(&self, state: AssociationState, clock: SharedClock) -> HandshakePeer {
    HandshakePeer::new(local(), remote().address().clone(), state, Arc::new(self.clone()), clock)
  }
}

impl HandshakeEvents for Probe {
  fn send_control(&self, message: Message) {
    let mut seen = self.0.lock().unwrap();
    if let Some(reply) = message.downcast_ref::<HandshakeRsp>() {
      assert_eq!(reply.from(), &local());
      seen.responses += 1;
    } else {
      let notice = message.downcast_ref::<Quarantined>().unwrap();
      assert_eq!((notice.from(), notice.to()), (&local(), &remote()));
      seen.notices += 1;
    }
  }
  fn is_heartbeat(&self, message: &Message) -> bool {
    message.downcast_ref::<&str>() == Some(&"selection heartbeat")
  }
  fn unknown_origin(&self, _: &HandshakeEnvelope) {
    self.0.lock().unwrap().unknown += 1;
  }
  fn missing_sender(&self, _: &HandshakeEnvelope) {
    self.0.lock().unwrap().missing += 1;
  }
  fn is_shutdown(&self) -> bool {
    self.0.lock().unwrap().shutdown
  }
  fn harmless_quarantine(&self, from: &UniqueAddress) {
    assert_eq!(from, &remote());
    self.0.lock().unwrap().harmless += 1;
  }
}

impl Actor for Probe {
  fn receive(&mut self, _: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    let mut seen = self.0.lock().unwrap();
    if let Some(ack) = msg.downcast_ref::<FlushAck>() {
      seen.flush.push(ack.expected_acks());
    } else {
      assert_eq!(msg.downcast_ref::<ActorSystemTerminatingAck>().unwrap().from(), &local());
      seen.hints += 1;
    }
    Ok(())
  }
}

impl OutHandler for Probe {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().pulled = true;
    Ok(())
  }
}

struct Sink {
  probe: Probe,
  outbound: bool,
}

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut seen = self.probe.0.lock().unwrap();
    if self.outbound {
      match cx.grab::<OutboundItem<u32>>(IN)? {
        | OutboundItem::HandshakeReq(req) => {
          assert_eq!(req, HandshakeReq::new(local(), remote().address().clone()));
          seen.requests += 1;
        },
        | OutboundItem::User(value) => seen.data.push(value),
      }
    } else {
      drop(cx.grab::<HandshakeEnvelope>(IN)?);
      seen.inbound += 1;
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.probe.0.lock().unwrap().error = Some(error.to_string());
    cx.fail_stage(error);
    Ok(())
  }
}

fn graph(probe: &Probe, stages: Vec<StageLogic>, outbound: bool) -> GraphInterpreter {
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(if outbound { probe.clone() } else { Probe::default() }));
  let mut sink = StageLogic::new(vec![stages.len()], vec![]);
  sink.set_in_handler(0, Box::new(Sink { probe: probe.clone(), outbound }));
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let connections = (0..=stages.len()).map(|i| Connection::new(Some((i, 0)), Some((i + 1, 0)))).collect();
  let mut all = vec![source];
  all.extend(stages);
  all.push(sink);
  GraphInterpreter::new(all, connections)
}

fn stage(blueprint: impl FlowStage, id: usize, timers: &StageTimerRegistry) -> StageLogic {
  let env = MaterializationEnv::empty().with_timers(timers.clone());
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env).with_stage_id(id);
  blueprint.create_logic_and_materialized_value(id - 1, id, &cx).unwrap().0
}

/// The control lane, the only one that probes an idle peer.
pub fn outbound(probe: &Probe, peer: HandshakePeer, timers: &StageTimerRegistry, unit: Duration) -> GraphInterpreter {
  lane(probe, peer, timers, unit, Some(unit * 3))
}

fn lane(
  probe: &Probe,
  peer: HandshakePeer,
  timers: &StageTimerRegistry,
  unit: Duration,
  liveness_probe_interval: Option<Duration>,
) -> GraphInterpreter {
  let settings =
    HandshakeSettings { timeout: unit * 5, retry_interval: unit, inject_interval: unit * 2, liveness_probe_interval };
  lane_with(probe, peer, timers, settings)
}

pub fn lane_with(
  probe: &Probe,
  peer: HandshakePeer,
  timers: &StageTimerRegistry,
  settings: HandshakeSettings,
) -> GraphInterpreter {
  graph(probe, vec![stage(OutboundHandshakeStage::<u32>::new(peer, settings), 1, timers)], true)
}

fn inbound(probe: &Probe, peer: &HandshakePeer, timers: &StageTimerRegistry, control: bool) -> GraphInterpreter {
  let mut graph = graph(
    probe,
    vec![
      stage(FlushReplierStage::new(peer.clone(), 3), 1, timers),
      stage(TerminationHintReplierStage::new(peer.clone(), control, UNIT), 2, timers),
      stage(InboundHandshakeStage::new(peer.clone(), control), 3, timers),
      stage(InboundQuarantineCheckStage::new(peer.clone(), false), 4, timers),
    ],
    false,
  );
  graph.init();
  graph.execute(100);
  graph
}

#[derive(Default)]
struct Time(AtomicU64);
impl Clock for Time {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

pub struct Streams {
  pub probe: Probe,
  pub peer: HandshakePeer,
  pub out: GraphInterpreter,
  pub timers: StageTimerRegistry,
  pub control_timers: StageTimerRegistry,
  pub ordinary_timers: StageTimerRegistry,
  /// What the ordinary outbound lane shows. It shares the peer with the control lane `out`.
  pub ordinary_probe: Probe,
  pub ordinary_out: GraphInterpreter,
  ordinary_out_timers: StageTimerRegistry,
  control: GraphInterpreter,
  ordinary: GraphInterpreter,
  time: Arc<Time>,
  sender: ActorRef,
  node: TestNode,
}

impl Streams {
  pub fn new(state: AssociationState) -> Self {
    let probe = Probe::default();
    let time = Arc::<Time>::default();
    let clock = SharedClock::new(time.clone());
    let peer = probe.peer(state, clock.clone());
    let registry = || StageTimerRegistry::new(clock.clone());
    let (timers, control_timers, ordinary_timers) = (registry(), registry(), registry());
    let out = outbound(&probe, peer.clone(), &timers, UNIT);
    let (ordinary_probe, ordinary_out_timers) = (Probe::default(), registry());
    let ordinary_out = lane(&ordinary_probe, peer.clone(), &ordinary_out_timers, UNIT, None);
    let control = inbound(&probe, &peer, &control_timers, true);
    let ordinary = inbound(&probe, &peer, &ordinary_timers, false);
    let mut node = TestNode::driven("handshake");
    let actor = probe.clone();
    let sender = node.system.actor_of(Props::new(move || actor.clone()));
    Self {
      probe,
      peer,
      out,
      timers,
      control_timers,
      ordinary_timers,
      ordinary_probe,
      ordinary_out,
      ordinary_out_timers,
      control,
      ordinary,
      time,
      sender,
      node,
    }
  }
  pub fn start(&mut self) {
    self.out.init();
    self.out.execute(100);
  }
  pub fn send(&mut self, msg: Message, control: bool, sender: bool) {
    self.send_from(remote().uid(), msg, control, sender);
  }

  pub fn send_from(&mut self, origin_uid: u64, msg: Message, control: bool, sender: bool) {
    self.receive(origin_uid, msg, control, sender);
    self.out.run_async_inputs(100, 100);
    self.out.execute(100);
  }

  pub fn receive(&mut self, origin_uid: u64, msg: Message, control: bool, sender: bool) {
    let env =
      HandshakeEnvelope { origin_uid, sender: sender.then(|| self.sender.clone()), recipient: None, message: msg };
    let graph = if control { &mut self.control } else { &mut self.ordinary };
    graph.invoke_stage_callback(0, |cx| cx.push(OUT, env).map_err(StreamError::from_protocol));
    graph.execute(100);
    self.node.advance(Duration::ZERO);
  }
  pub fn data(&mut self, value: u32) {
    self.out.invoke_stage_callback(0, |cx| cx.push(OUT, value).map_err(StreamError::from_protocol));
    self.out.execute(100);
  }
  pub fn start_ordinary(&mut self) {
    self.ordinary_out.init();
    self.ordinary_out.execute(100);
  }
  pub fn ordinary_data(&mut self, value: u32) {
    self.ordinary_out.invoke_stage_callback(0, |cx| cx.push(OUT, value).map_err(StreamError::from_protocol));
    self.ordinary_out.execute(100);
  }
  pub fn end_control(&mut self) {
    self.control.invoke_stage_callback(0, |cx| {
      cx.complete(OUT);
      Ok(())
    });
    self.control.execute(100);
  }

  pub fn tick(&mut self, seconds: u64) {
    self.time.0.fetch_add(seconds, Ordering::Relaxed);
    self.timers.fire_due(&mut self.out, 100);
    self.ordinary_out_timers.fire_due(&mut self.ordinary_out, 100);
    self.control_timers.fire_due(&mut self.control, 100);
    self.ordinary_timers.fire_due(&mut self.ordinary, 100);
  }
}
impl Drop for Streams {
  fn drop(&mut self) {
    self.out.finish();
    self.ordinary_out.finish();
    self.control.finish();
    self.ordinary.finish();
    self.node.system.terminate();
    self.node.system.run_until_idle();
  }
}
