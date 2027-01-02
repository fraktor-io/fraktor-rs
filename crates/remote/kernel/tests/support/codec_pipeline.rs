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

use super::{
  flush_serializer::FlushSerializer,
  scripted_failure::{FailureKind, ScriptedFailure},
  serializing_system,
  stage_pipe::Pipe,
};
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    Dropped,
  },
  event::EventClass,
  serialization::{SerializationSettings, SerializerId},
};
use fraktor_remote_domain::{artery_codec_stage::partition_inbound_lane, instrument_metadata::InstrumentId};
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
  serialization::ArteryMessageSerializer,
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort};
use fraktor_stream_kernel::kernel::{async_time::ManualClock, operators::TypedFlowStage};
use std::time::Duration;
use std::{
  borrow::Cow,
  mem,
  panic::panic_any,
  sync::{atomic::AtomicUsize, Arc, Mutex},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Packet {
  Handshake,
  Flush,
  Data(u8),
  /// Data for the actor that a peer deploys here.
  Deployed(u8),
  EncodeError,
  /// The serializer panics.
  EncodePanic,
  BadPayload,
  /// The deserializer panics.
  DecodePanic,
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
struct Serializer {
  artery: u32,
  flush: (u32, &'static str),
  failures: Failures,
}

/// How the failures of a serializer behave.
#[derive(Clone, Copy, Default)]
pub struct Failures {
  /// They panic when they are formatted or dropped.
  pub are_hostile: bool,
  /// A failure has the text that it should have, and another class.
  pub have_wrong_kind: bool,
}

impl Failures {
  pub fn returned(self, text: &'static str) -> ScriptedFailure {
    let kind = if self.have_wrong_kind { FailureKind::IllegalState } else { FailureKind::NotSerializable };
    self.failure(kind, text)
  }

  const fn failure(self, kind: FailureKind, text: &'static str) -> ScriptedFailure {
    ScriptedFailure {
      kind,
      text,
      text_panics: self.are_hostile,
      gives_text_once: false,
      texts: AtomicUsize::new(0),
      drop_panics: self.are_hostile,
    }
  }

  pub fn panic(self, text: &'static str) -> ! {
    panic_any(self.failure(FailureKind::IllegalState, text))
  }
}

impl RemoteSerializerPort<Packet> for Serializer {
  type Error = ScriptedFailure;
  fn identifier(&self, p: &Packet) -> Result<u32, ScriptedFailure> {
    if *p == Packet::Data(250) {
      return Err(self.failures.returned("no serializer"));
    }
    Ok(match p {
      | Packet::Handshake => self.artery,
      | Packet::Flush => self.flush.0,
      | _ => 71,
    })
  }
  fn manifest<'a>(&'a self, p: &'a Packet) -> Result<Cow<'a, str>, ScriptedFailure> {
    Ok(Cow::Borrowed(match p {
      | Packet::Data(251) => return Err(self.failures.returned("no manifest")),
      | Packet::Data(252) => "not ASCII: é",
      | Packet::Handshake => "d",
      | Packet::Flush => self.flush.1,
      | _ => "data",
    }))
  }
  fn serialize(&self, p: &Packet, write: &mut dyn FnMut(&[u8])) -> Result<(), ScriptedFailure> {
    match p {
      | Packet::Handshake => {
        write(&HandshakeReq::new(peer(), Address::with_host_port("pekko", "local", "host", 2501)).encode().unwrap())
      },
      | Packet::Flush => {},
      | Packet::EncodeError => return Err(self.failures.returned("not serializable")),
      | Packet::Data(253) => write(&[0; 513]),
      | Packet::EncodePanic => self.failures.panic("serializer unwound"),
      | Packet::Data(n) | Packet::Deployed(n) => write(&[*n]),
      | Packet::BadPayload => write(&[0]),
      | Packet::DecodePanic => write(&[255]),
    }
    Ok(())
  }
  fn deserialize(&self, id: u32, manifest: &str, bytes: &[u8]) -> Result<Packet, ScriptedFailure> {
    match (id, manifest, bytes) {
      | (id, "d", bytes) if id == self.artery => HandshakeReq::decode(bytes).ok().map(|_| Packet::Handshake),
      | (id, manifest, []) if (id, manifest) == self.flush => Some(Packet::Flush),
      | (71, "data", [255]) => self.failures.panic("deserializer unwound"),
      | (71, "data", [n]) if *n > 0 => Some(Packet::Data(*n)),
      | _ => None,
    }
    .ok_or_else(|| self.failures.returned("unreadable"))
  }
}

/// A stage whose clock stands still.
pub(super) fn pipe<I: Send + 'static, O: Send + 'static>(stage: impl TypedFlowStage<In = I, Out = O>) -> Pipe<I, O> {
  Pipe::with_clock(stage, Arc::new(ManualClock::new(Duration::ZERO)))
}

/// The path of an actor that the peer deployed on this system.
const DEPLOYED_PATH: &str = "/remote/pekko/peer@remote:2500/user/target";

type Decoded = LaneEnvelope<PooledFrame>;
pub struct Pipeline {
  _system: ActorSystem,
  created: Arc<Mutex<bool>>,
  deployed: ActorRef,
  association: Arc<Mutex<Option<CodecAssociation>>>,
  pub pool: Arc<EnvelopeBufferPool>,
  pub events: Arc<Mutex<Vec<&'static str>>>,
  reports: Reports,
  capacity: usize,
  /// Whether the last message for the deployed actor got the reference of that actor.
  pub reached: bool,
  slots: Arc<OutboundEnvelopePool<Packet>>,
  encoder: Pipe<ReusableOutboundEnvelope<Packet>, PooledFrame>,
  decoder: Pipe<PooledFrame, Decoded>,
  handshake: Pipe<Decoded, Decoded>,
  flush: Pipe<Decoded, Decoded>,
  lanes: Vec<Pipe<Decoded, LaneEnvelope<Packet>>>,
}

/// A text of the event stream, and the class of the failure that caused it, if a serializer threw one.
pub type Report = (String, Option<FailureKind>);
pub(super) type Reports = Arc<Mutex<Vec<Report>>>;

pub(super) fn record_reports(system: &mut ActorSystem) -> Reports {
  let reports = Arc::new(Mutex::new(Vec::new()));
  let seen = reports.clone();
  let listener = system.function_ref("reports", move |_, message| {
    let report = if let Some(error) = message.downcast_ref::<Error>() {
      let kind = error.with_cause_ref(|failure: &ScriptedFailure| failure.kind).expect("nobody else reads the cause");
      (format!("{} {}", error.message().unwrap_or_default(), error.cause_message().unwrap_or_default()), kind)
    } else {
      let dropped = message.downcast_ref::<Dropped>().expect("an error or a dropped message");
      let packet = dropped.message().downcast_ref::<Packet>().expect("the message itself");
      let sender = dropped.sender().map(ActorRef::uid);
      (format!("{packet:?} from {sender:?} to {}: {}", dropped.recipient().uid(), dropped.reason()), None)
    };
    seen.lock().unwrap().push(report);
  });
  for class in [EventClass::of::<Error>(), EventClass::of::<Dropped>()] {
    assert!(system.event_stream().subscribe(Some(listener.clone()), class));
  }
  reports
}

/// How the settings of the system differ from the default ones.
#[derive(Clone, Copy)]
pub enum Binding {
  /// The Artery serializer has this identifier.
  Artery(u32),
  /// `Flush` has a serializer of its own.
  OwnFlush,
}

impl Pipeline {
  pub fn new(n: usize, binding: Option<Binding>) -> Self {
    Self::with_failures(n, binding, Failures::default())
  }

  pub fn with_failures(n: usize, binding: Option<Binding>, failures: Failures) -> Self {
    let (artery, flush, mut system) = match binding {
      | None => (17, (17, "o"), serializing_system::start_system()),
      | Some(Binding::Artery(id)) => {
        let settings =
          SerializationSettings::default().with_identifier(ArteryMessageSerializer::NAME, SerializerId::new(id as i32));
        (id, (id, "o"), serializing_system::start_system_with(ActorSystemSetup::empty().with_setup(settings)))
      },
      | Some(Binding::OwnFlush) => {
        let flush = (FlushSerializer::ID, FlushSerializer::MANIFEST);
        (
          17,
          flush,
          serializing_system::start_system_with(ActorSystemSetup::empty().with_setup(FlushSerializer::setup())),
        )
      },
    };
    let serializer = Serializer { artery, flush, failures };
    let weak = system.downgrade();
    // The contract fixes the lane of this actor, which its random incarnation decides (`ArteryTransport.scala:1039-1042`).
    let deployed = (0..)
      .map(|n| system.function_ref(&format!("deployed-{n}"), |_, _| {}))
      .find(|actor| partition_inbound_lane(2, actor.uid() as u64, 4) == 1)
      .unwrap();
    let reports = record_reports(&mut system);
    let created = Arc::new(Mutex::new(false));
    let (exists, target) = (created.clone(), deployed.clone());
    let find = move |path: &ActorPath| {
      assert_eq!(path.to_string_without_address(), DEPLOYED_PATH);
      exists.lock().unwrap().then(|| target.clone())
    };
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
    let encoder = EncoderStage::new(system.downgrade(), 4, pool.clone(), serializer.clone())
      .with_association(move || outbound.lock().unwrap().clone())
      .with_instruments(move || instruments(sent.clone()));
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let now = clock.clone();
    let decoder = DecoderStage::new(
      system.downgrade(),
      move |_| lookup.lock().unwrap().clone(),
      move || now.now().as_nanos() as u64,
    )
    .with_remote_daemon(find);
    Self {
      _system: system,
      created,
      deployed,
      events,
      reports,
      pool,
      association,
      capacity,
      reached: false,
      slots,
      encoder: pipe(encoder),
      decoder: Pipe::with_clock(decoder, clock),
      handshake: pipe(DuplicateHandshakeReqStage::new(n, weak.clone())),
      flush: pipe(DuplicateFlushStage::new(n, weak.clone())),
      lanes: (0..n)
        .map(|_| {
          let log = received.clone();
          pipe(
            DeserializerStage::new(weak.clone(), serializer.clone()).with_instruments(move || instruments(log.clone())),
          )
        })
        .collect(),
    }
  }
  /// Takes what the event stream carried about messages that the serializer gave up.
  pub fn take_reports(&self) -> Vec<Report> {
    mem::take(&mut self.reports.lock().unwrap())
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
    let recipient = match p {
      | Packet::Data(_) => Some("pekko://peer@remote:2500/user/target#2".to_owned()),
      | Packet::Deployed(_) => Some(format!("fraktor://serializers{DEPLOYED_PATH}")),
      | _ => None,
    };
    if let Some(recipient) = recipient {
      envelope =
        envelope.with_recipient(Arc::from(recipient)).with_sender(Arc::from("pekko://peer@remote:2500/user/source#7"));
    }
    let output = self.encoder.run(self.slots.acquire(envelope)).pop();
    assert_eq!(self.slots.available(), 1, "encoder retained the outbound slot");
    output
  }
  pub fn consume(&mut self, frame: PooledFrame) -> Vec<(usize, Packet)> {
    self.route(frame, |lane| lane)
  }
  pub fn route(&mut self, frame: PooledFrame, select: impl Fn(usize) -> usize) -> Vec<(usize, Packet)> {
    let decoded = self.decoder.run(frame);
    self.route_decoded(decoded, select)
  }
  fn route_decoded(&mut self, frames: Vec<Decoded>, select: impl Fn(usize) -> usize) -> Vec<(usize, Packet)> {
    let mut result = Vec::new();
    for decoded in frames {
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
              let recipient = delivered.recipient.unwrap();
              if recipient.path().elements() == ["user", "target"] {
                assert_eq!(recipient.uid(), 2);
              } else {
                self.reached = recipient == self.deployed;
                assert_eq!(recipient.is_empty_local(), !self.reached);
              }
            }
            result.push((lane, delivered.message));
          }
        }
      }
    }
    result
  }
  /// Creates the actor that a peer deploys.
  pub fn deploy(&self) {
    *self.created.lock().unwrap() = true;
  }
  /// Whether the decoder holds an envelope back until its recipient exists.
  pub fn is_waiting(&self) -> bool {
    self.decoder.is_retrying()
  }
  /// Lets time pass for the decoder, and routes what it then passes on.
  pub fn advance(&mut self, by: Duration) -> Vec<(usize, Packet)> {
    self.decoder.advance(by);
    let decoded = self.decoder.drain();
    self.route_decoded(decoded, |lane| lane)
  }
  pub fn cancel_decoder(&mut self) {
    self.decoder.cancel();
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
    self.flush.cancel();
    self.flush.output.lock().unwrap().clear();
    assert_eq!(self.held(), 0, "cancel must release unconsumed lane copies");
    self.reset_flush(self.lanes.len());
  }

  pub fn reset_flush(&mut self, lanes: usize) {
    self.flush = pipe(DuplicateFlushStage::new(lanes, self._system.downgrade()));
  }
  pub fn send(&mut self, p: Packet) -> Vec<(usize, Packet)> {
    self.encode(p).map_or_else(Vec::new, |frame| self.consume(frame))
  }
}
