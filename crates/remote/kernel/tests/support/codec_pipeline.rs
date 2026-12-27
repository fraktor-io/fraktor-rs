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

//! A graph interpreter for each boundary, including an independent deserializer per lane.

use super::serializing_system;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::CompressionValues,
    codec_stages::{DecoderStage, DeserializerStage, DuplicateFlushStage, DuplicateHandshakeReqStage, EncoderStage},
  },
  compression::TableKind,
  control::{HandshakeReq, UniqueAddress},
  envelope::{
    CodecAssociation, EnvelopeBufferPool, LaneEnvelope, OutboundEnvelope, OutboundEnvelopePool, PooledFrame,
    ReusableOutboundEnvelope,
  },
  instrument::{InstrumentError, InstrumentedMessage, RemoteInstrument, RemoteInstruments},
};
use fraktor_remote_kernel_domain::instrument_metadata::InstrumentId;
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::TypedFlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use std::time::Duration;
use std::{
  borrow::Cow,
  marker::PhantomData,
  mem,
  sync::{Arc, Mutex},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Packet {
  Handshake,
  Flush,
  Data(u8),
  EncodeError,
  BadPayload,
}

fn peer() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "peer", "remote", 2500), 4)
}

struct Clock;
impl RemoteClockPort for Clock {
  fn now_nanos(&self) -> u64 {
    0
  }
}

struct Tap(Arc<Mutex<Vec<&'static str>>>);

impl RemoteInstrument<Packet> for Tap {
  fn identifier(&self) -> InstrumentId {
    InstrumentId::new(1).unwrap()
  }
  fn write_metadata(
    &mut self,
    _: &InstrumentedMessage<'_, Packet>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    write(&[17, 23]);
    self.0.lock().unwrap().push("write");
    Ok(())
  }
  fn message_sent(
    &mut self,
    _: &InstrumentedMessage<'_, Packet>,
    size: usize,
    _: Duration,
  ) -> Result<(), InstrumentError> {
    assert!(size > 28);
    self.0.lock().unwrap().push("sent");
    Ok(())
  }
  fn read_metadata(&mut self, _: &InstrumentedMessage<'_, Packet>, frame: &[u8]) -> Result<(), InstrumentError> {
    assert!(frame.starts_with(&[17, 23]));
    self.0.lock().unwrap().push("read");
    Ok(())
  }
  fn message_received(
    &mut self,
    _: &InstrumentedMessage<'_, Packet>,
    size: usize,
    _: Duration,
  ) -> Result<(), InstrumentError> {
    assert!(size > 28);
    self.0.lock().unwrap().push("received");
    Ok(())
  }
}

fn instruments(events: Arc<Mutex<Vec<&'static str>>>) -> RemoteInstruments<Packet> {
  RemoteInstruments::new(vec![Box::new(Tap(events))], Clock, |_| panic!("invalid instrument metadata"))
}

#[derive(Clone)]
struct Serializer;
impl RemoteSerializerPort<Packet> for Serializer {
  type Error = ();
  fn identifier(&self, p: &Packet) -> Result<u32, ()> {
    Ok(if matches!(p, Packet::Handshake | Packet::Flush) { 17 } else { 71 })
  }
  fn manifest<'a>(&'a self, p: &'a Packet) -> Result<Cow<'a, str>, ()> {
    Ok(Cow::Borrowed(match p {
      | Packet::Handshake => "d",
      | Packet::Flush => "o",
      | _ => "data",
    }))
  }
  fn serialize(&self, p: &Packet, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    match p {
      | Packet::Handshake => {
        write(&HandshakeReq::new(peer(), Address::with_host_port("pekko", "local", "host", 2501)).encode().unwrap())
      },
      | Packet::Flush => {},
      | Packet::Data(253) => write(&[0; 513]),
      | Packet::Data(254) => panic!("serializer unwound"),
      | Packet::Data(n) => write(&[*n]),
      | Packet::EncodeError => return Err(()),
      | Packet::BadPayload => write(&[0]),
    }
    Ok(())
  }
  fn deserialize(&self, id: u32, manifest: &str, bytes: &[u8]) -> Option<Packet> {
    match (id, manifest, bytes) {
      | (17, "d", bytes) => HandshakeReq::decode(bytes).ok().map(|_| Packet::Handshake),
      | (17, "o", []) => Some(Packet::Flush),
      | (71, "data", [255]) => panic!("deserializer unwound"),
      | (71, "data", [n]) if *n > 0 => Some(Packet::Data(*n)),
      | _ => None,
    }
  }
}

struct Upstream;
impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}
struct Collector<T>(Arc<Mutex<Vec<T>>>);
impl<T: Send + 'static> InHandler for Collector<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(cx.grab(InletId::new(0))?);
    Ok(())
  }
  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    panic!("unexpected stage failure: {error:?}")
  }
}

struct Pipe<I, O> {
  graph: GraphInterpreter,
  output: Arc<Mutex<Vec<O>>>,
  input: PhantomData<I>,
}

impl<I: Send + 'static, O: Send + 'static> Pipe<I, O> {
  fn new(stage: impl TypedFlowStage<In = I, Out = O>) -> Self {
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    let (operator, _) = stage.create_logic_and_materialized_value(0, 1, &cx).unwrap();
    let output = Arc::new(Mutex::new(Vec::new()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Upstream));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Collector(output.clone())));
    let mut graph = GraphInterpreter::new(
      vec![source, operator, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    graph.execute(100);
    let mut pipe = Self { graph, output, input: PhantomData };
    pipe.pull();
    pipe
  }
  fn pull(&mut self) {
    self.graph.with_stage_context(2, |cx| cx.pull(InletId::new(0)).unwrap()).unwrap();
    self.graph.execute(100);
  }
  fn push(&mut self, input: I) {
    self.graph.with_stage_context(0, |cx| cx.push(OutletId::new(0), input).unwrap()).unwrap();
    self.graph.execute(100);
  }
  fn run(&mut self, input: I) -> Vec<O> {
    self.push(input);
    for _ in 0..16 {
      if self.graph.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap() {
        return mem::take(&mut self.output.lock().unwrap());
      }
      self.pull();
    }
    panic!("stage did not resume upstream demand")
  }
}

type Decoded = LaneEnvelope<PooledFrame>;
pub struct Pipeline {
  _system: ActorSystem,
  association: Arc<Mutex<Option<CodecAssociation>>>,
  pub pool: Arc<EnvelopeBufferPool>,
  pub events: Arc<Mutex<Vec<&'static str>>>,
  capacity: usize,
  slots: Arc<OutboundEnvelopePool<Packet>>,
  encoder: Pipe<ReusableOutboundEnvelope<Packet>, PooledFrame>,
  decoder: Pipe<PooledFrame, Decoded>,
  handshake: Pipe<Decoded, Decoded>,
  flush: Pipe<Decoded, Decoded>,
  lanes: Vec<Pipe<Decoded, LaneEnvelope<Packet>>>,
}

impl Pipeline {
  pub fn new(n: usize) -> Self {
    let system = serializing_system::start_system();
    let capacity = n + 1;
    let pool = Arc::new(EnvelopeBufferPool::new(512, capacity));
    let buffers: Vec<_> = (0..capacity).map(|_| pool.acquire()).collect();
    for buffer in buffers {
      pool.release(buffer);
    }
    let slots = Arc::new(OutboundEnvelopePool::new(1));
    drop(slots.acquire(OutboundEnvelope::new(Packet::Flush)));
    let association = Arc::new(Mutex::new(None));
    let lookup = association.clone();
    let outbound = association.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let sent = events.clone();
    let received = events.clone();
    let encoder = EncoderStage::new(4, pool.clone(), Serializer)
      .with_association(move || outbound.lock().unwrap().clone())
      .with_instruments(move || instruments(sent.clone()));
    let decoder = DecoderStage::new(system.downgrade(), None, move |_| lookup.lock().unwrap().clone(), || 0);
    Self {
      _system: system,
      events,
      pool,
      association,
      capacity,
      slots,
      encoder: Pipe::new(encoder),
      decoder: Pipe::new(decoder),
      handshake: Pipe::new(DuplicateHandshakeReqStage::new(n)),
      flush: Pipe::new(DuplicateFlushStage::new(n)),
      lanes: (0..n)
        .map(|_| {
          let log = received.clone();
          Pipe::new(DeserializerStage::new(Serializer).with_instruments(move || instruments(log.clone())))
        })
        .collect(),
    }
  }
  pub fn associate(&self) {
    *self.association.lock().unwrap() = Some(CodecAssociation::new(peer(), CompressionValues::default()).unwrap());
  }
  pub fn advertise(&self) {
    let association = self.association.lock().unwrap().clone().unwrap();
    for kind in [TableKind::ActorRef, TableKind::Manifest] {
      let offer = association.next_advertisement(kind, &peer()).expect("sampled header");
      let ack = association.receive(offer, &peer()).expect("installed table");
      assert!(association.receive(ack, &peer()).is_none(), "acknowledgements do not create replies");
    }
  }
  pub fn held(&self) -> usize {
    self.capacity - self.pool.available()
  }
  pub fn assert_returned(&self) {
    assert_eq!(self.slots.available(), 1, "outbound slot still held");
    assert_eq!(self.held(), 0, "frame still held");
  }
  pub fn encode(&mut self, p: Packet) -> Option<PooledFrame> {
    let mut envelope = OutboundEnvelope::new(p);
    if matches!(p, Packet::Data(_)) {
      envelope = envelope
        .with_recipient(Arc::from("pekko://peer@remote:2500/user/target#2"))
        .with_sender(Arc::from("pekko://peer@remote:2500/user/source#7"));
    }
    let output = self.encoder.run(self.slots.acquire(envelope)).pop();
    assert_eq!(self.slots.available(), 1, "encoder retained the outbound slot");
    output
  }
  pub fn consume(&mut self, frame: PooledFrame) -> Vec<(usize, Packet)> {
    self.route(frame, |lane| lane)
  }
  pub fn route(&mut self, frame: PooledFrame, select: impl Fn(usize) -> usize) -> Vec<(usize, Packet)> {
    let mut result = Vec::new();
    for decoded in self.decoder.run(frame) {
      for request in self.handshake.run(decoded) {
        for item in self.flush.run(request) {
          let lane = select(item.partition(self.lanes.len()));
          for delivered in self.lanes[lane].run(item) {
            assert_eq!(delivered.association.is_some(), self.association.lock().unwrap().is_some());
            if !matches!(delivered.message, Packet::Data(_)) {
              assert_eq!(delivered.lane, lane);
            }
            if matches!(delivered.message, Packet::Data(_)) {
              assert_eq!(delivered.sender.unwrap().uid(), 7);
              assert_eq!(delivered.recipient.unwrap().uid(), 2);
            }
            result.push((lane, delivered.message));
          }
        }
      }
    }
    result
  }
  pub fn clear_association(&self) {
    self.association.lock().unwrap().take();
  }
  pub fn cancel_flush(&mut self, frame: PooledFrame) {
    let decoded = self.decoder.run(frame).pop().unwrap();
    let request = self.handshake.run(decoded).pop().unwrap();
    self.flush.push(request);
    assert_eq!(self.flush.output.lock().unwrap().len(), 1);
    assert_eq!(self.held(), self.lanes.len());
    self.flush.graph.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None)).unwrap();
    self.flush.graph.execute(100);
    self.flush.output.lock().unwrap().clear();
    assert_eq!(self.held(), 0, "cancel must release unconsumed lane copies");
    self.reset_flush(self.lanes.len());
  }

  pub fn reset_flush(&mut self, lanes: usize) {
    self.flush = Pipe::new(DuplicateFlushStage::new(lanes));
  }
  pub fn send(&mut self, p: Packet) -> Vec<(usize, Packet)> {
    self.encode(p).map_or_else(Vec::new, |frame| self.consume(frame))
  }
}
