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

//! The minimal Artery connection of stage 1B (#2404): two systems complete their handshake over
//! control-stream bytes only, through `OutboundConnection` and `InboundConnection`, and then
//! exchange a user message.

extern crate fraktor_remote_testkit;

use std::{
  borrow::Cow,
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_remote_domain::{
  envelope_header::{ControlManifest, EnvelopeHeaderError, FixedHeader},
  framing::{FrameLength, FrameLengthError, FrameLimits, StreamId, TcpMagic},
  handshake::HandshakePhase,
};
use fraktor_remote_kernel::kernel::{
  compression::InboundSampling,
  connection::{
    ConnectionError, ControlConnection, InboundConnection, InboundEvent, OutboundConnection, OwnControlLane,
  },
  control::{ControlCodec, ControlPayload, HandshakeReq, HandshakeRsp, ProtoWriter, UniqueAddress},
  envelope::{EnvelopeDecoder, EnvelopeError, EnvelopeHeader, HeaderRef, OutboundEnvelope},
  framing::{ChunkOutcome, FramingError, FramingPhase, TcpFramingDecoder},
  handshake::{
    ArteryAssociation, AssociationState, HandshakeMessage, HandshakeOutlet, HandshakeTransportSettings, OutboundItem,
  },
  quarantine::{Quarantined, ThisActorSystemQuarantinedEvent},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort, RemoteTransportPort, TimerKey};

/// The bytes one system wrote to its outbound connection.
#[derive(Clone, Default)]
struct Socket {
  bytes: Rc<RefCell<Vec<u8>>>,
  closed: Rc<Cell<bool>>,
}

impl Socket {
  fn drain(&self) -> Vec<u8> {
    take(&mut *self.bytes.borrow_mut())
  }
}

impl RemoteTransportPort for Socket {
  fn write(&mut self, bytes: &[u8]) {
    self.bytes.borrow_mut().extend_from_slice(bytes);
  }

  fn close(&mut self) {
    self.closed.set(true);
  }
}

/// Strings with serializer `99` and the supplied manifest. It panics when it reads `"panic"`.
struct Strings<'a>(&'a str);

impl RemoteSerializerPort<String> for Strings<'_> {
  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(self.0))
  }

  type Error = ();

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    assert_ne!(bytes, b"panic", "the deserializer panics");
    (serializer == 99 && manifest == self.0).then(|| String::from_utf8(bytes.to_vec()).ok()).flatten().ok_or(())
  }
}

struct NoTimers;

impl RemoteTimerPort for NoTimers {
  fn schedule_once(&mut self, _key: TimerKey, _delay: Duration) {}

  fn schedule_with_fixed_delay(&mut self, _key: TimerKey, _interval: Duration) {}

  fn cancel(&mut self, _key: TimerKey) {}
}

struct Epoch;

impl RemoteClockPort for Epoch {
  fn now_nanos(&self) -> u64 {
    0
  }
}

type Outbound = ControlConnection<String, Socket, Strings<'static>>;

/// One system: its association with the peer, its outbound socket, and its inbound connection.
struct System {
  association: ArteryAssociation<OutboundEnvelope<String>, Outbound, NoTimers, Epoch>,
  sampling: InboundSampling<NoTimers, Epoch>,
  socket: Socket,
  inbound: InboundConnection<String, Strings<'static>>,
  delivered: Vec<String>,
  dropped: Vec<EnvelopeError>,
  quarantined: Vec<ThisActorSystemQuarantinedEvent>,
}

impl System {
  fn new(local: UniqueAddress, remote: Address) -> Self {
    let socket = Socket::default();
    let outbound = Outbound::new(socket.clone(), Strings("s"), TcpMagic::DEFAULT, local.uid());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
      AssociationState::new(),
      outbound,
      NoTimers,
      Epoch,
    );
    let inbound = InboundConnection::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], FrameLimits::DEFAULT, Strings("s"));
    let sampling = InboundSampling::new(NoTimers, Epoch);
    Self { association, sampling, socket, inbound, delivered: Vec::new(), dropped: Vec::new(), quarantined: Vec::new() }
  }

  fn receive(&mut self, bytes: &[u8]) {
    self.try_receive(bytes).expect("well-formed framing");
  }

  fn try_receive(&mut self, bytes: &[u8]) -> Result<(), ConnectionError> {
    let Self { delivered, dropped, quarantined, .. } = self;
    self.inbound.receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
      | InboundEvent::Delivered { message, .. } => delivered.push(message),
      | InboundEvent::Refused { .. } => {},
      | InboundEvent::Dropped(error) => dropped.push(error),
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => quarantined.push(event),
    })
  }
}

fn protobuf(encode: impl FnOnce(&mut ProtoWriter)) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  encode(&mut writer);
  writer.finish()
}

#[test]
fn handshake_response_accepts_redundant_tag_and_length_without_truncating_uid() {
  let from = UniqueAddress::new(Address::with_host_port("pekko", "peer", "host", 1001), (1_u64 << 32) + 1);
  let response = HandshakeRsp::new(from);
  let message = response.encode().expect("response has a complete address");
  assert_eq!(message[0], 10);
  assert_eq!(usize::from(message[1]), message.len() - 2);
  let mut redundant = vec![0x8a, 0x80, 0x80, 0x80, 0x10, message[1] | 0x80, 0x80, 0x80, 0x80, 0x10];
  redundant.extend_from_slice(&message[2..]);
  assert_eq!(HandshakeRsp::decode(&redundant), Ok(response));
}

#[test]
fn protobuf_merges_split_handshake_messages_in_wire_order() {
  let address_begin = protobuf(|writer| {
    writer.bytes::<1>(b"pekko");
    writer.bytes::<2>(b"old");
  });
  let address_end = protobuf(|writer| {
    writer.bytes::<2>(b"a");
    writer.bytes::<3>(b"h");
    writer.varint::<4>(1001);
  });
  let from_begin = protobuf(|writer| {
    writer.bytes::<1>(&address_begin);
    writer.varint::<2>(99);
  });
  let from_end = protobuf(|writer| {
    writer.bytes::<1>(&address_end);
    writer.varint::<2>(1);
  });
  let from = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1001), 1);
  let to = Address::with_host_port("pekko", "b", "i", 1002);
  let request = HandshakeReq::new(from.clone(), to.clone());
  let split_request = protobuf(|writer| {
    writer.bytes::<1>(&from_begin);
    writer.bytes::<2>(&UniqueAddress::encode_address(&to).expect("complete destination"));
    writer.bytes::<1>(&from_end);
  });
  let unsplit_request = request.encode().expect("complete request");
  ControlPayload::check(ControlManifest::HandshakeReq, &split_request).expect("required fields span both occurrences");
  assert_eq!(HandshakeReq::decode(&unsplit_request), Ok(request));
  assert_eq!(HandshakeReq::decode(&split_request), HandshakeReq::decode(&unsplit_request));

  let split_response = protobuf(|writer| {
    writer.bytes::<1>(&from_begin);
    writer.bytes::<1>(&from_end);
  });
  let response = HandshakeRsp::new(from);
  let unsplit_response = response.encode().expect("complete response");
  ControlPayload::check(ControlManifest::HandshakeRsp, &split_response).expect("required fields span both occurrences");
  assert_eq!(HandshakeRsp::decode(&unsplit_response), Ok(response));
  assert_eq!(HandshakeRsp::decode(&split_response), HandshakeRsp::decode(&unsplit_response));
}

#[test]
fn two_systems_complete_the_handshake_over_bytes() {
  let address_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let address_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut a = System::new(address_a.clone(), address_b.address().clone());
  let mut b = System::new(address_b.clone(), address_a.address().clone());

  a.association.pull();
  assert_eq!(a.association.phase(), HandshakePhase::Waiting);
  b.receive(&a.socket.drain());
  assert_eq!(b.association.state().peer_uid(), Some(address_a.uid()));

  a.receive(&b.socket.drain());
  assert_eq!(a.association.phase(), HandshakePhase::Completed);
  assert_eq!(a.association.state().peer_uid(), Some(address_b.uid()));

  for (index, message) in ["hello", "", "こんにちは"].into_iter().enumerate() {
    a.association.offer(OutboundEnvelope::new(message.to_owned())).expect("the lane takes the offer");
    a.association.pull();
    a.association.push_next();
    b.receive(&a.socket.drain());
    assert_eq!(b.delivered.len(), index + 1);
    assert_eq!(b.delivered[index], message);
  }
}

#[test]
fn a_request_on_an_ordinary_lane_is_answered_on_the_control_stream() {
  // Pekko v2.0.0 Handshake.scala:278-285 answers with inboundContext.sendControl, whatever stream
  // the request came on, so a system that starts on an ordinary lane still completes.
  let address_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let address_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let lane_a = Socket::default();
  let ordinary =
    OutboundConnection::new(lane_a.clone(), Strings("s"), TcpMagic::DEFAULT, StreamId::Ordinary, address_a.uid());
  let mut a = ArteryAssociation::new(
    address_a.clone(),
    address_b.address().clone(),
    HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
    AssociationState::new(),
    ordinary,
    NoTimers,
    Epoch,
  );
  let mut b = System::new(address_b.clone(), address_a.address().clone());
  let control_b = Socket::default();
  let response = HandshakeMessage::Response(HandshakeRsp::new(address_b.clone()));
  let expected = ControlCodec::encode(&response, address_b.uid()).expect("encodable response");
  let maximum = u32::try_from(expected.len() - FrameLength::WIDTH).unwrap();
  let mut b_control = Outbound::with_limits(
    control_b.clone(),
    Strings("s"),
    TcpMagic::DEFAULT,
    address_b.uid(),
    FrameLimits::new(maximum, 0),
  );
  let mut a_control = Outbound::new(Socket::default(), Strings("s"), TcpMagic::DEFAULT, address_a.uid());

  b_control.push(OutboundItem::User(OutboundEnvelope::new("x".repeat(expected.len()))));
  assert!(control_b.drain().is_empty());
  assert_eq!(b_control.connection().dropped_messages(), 1);
  a.pull();
  assert_eq!(a.phase(), HandshakePhase::Waiting);
  b.inbound
    .receive(&lane_a.drain(), &mut b.association, &mut b.sampling, &mut b_control, |event| match event {
      | InboundEvent::Delivered { .. } => panic!("handshake is not a user message"),
      | InboundEvent::Refused { .. } => {},
      | InboundEvent::Dropped(error) => panic!("the envelope decodes: {error:?}"),
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
    })
    .expect("well-formed framing");
  assert_eq!(b.association.state().peer_uid(), Some(address_a.uid()));
  let answer = control_b.drain();
  assert_eq!(answer, framed(StreamId::Control, &[&expected]));
  assert_eq!(b_control.connection().dropped_messages(), 1);
  assert!(b.socket.drain().is_empty(), "nothing went out on the lane of B");
  assert_eq!(b.inbound.end_of_input(), Ok(()), "EOF after a complete request");

  let mut inbound_a = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], Strings("s"));
  inbound_a
    .receive(&answer, &mut a, &mut InboundSampling::new(NoTimers, Epoch), &mut a_control, |event| match event {
      | InboundEvent::Delivered { .. } => panic!("handshake is not a user message"),
      | InboundEvent::Refused { .. } => {},
      | InboundEvent::Dropped(error) => panic!("the envelope decodes: {error:?}"),
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
    })
    .expect("well-formed framing");
  assert_eq!(a.phase(), HandshakePhase::Completed);
}

#[test]
fn an_oversize_handshake_response_keeps_registration_and_the_control_connection() {
  let requester = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let responder = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut a = System::new(requester.clone(), responder.address().clone());
  let mut b = System::new(responder.clone(), requester.address().clone());
  let response = HandshakeMessage::Response(HandshakeRsp::new(responder.clone()));
  let frame = ControlCodec::encode(&response, responder.uid()).expect("encodable response");
  let limit = u32::try_from(frame.len() - FrameLength::WIDTH - 1).unwrap();
  let wire = Socket::default();
  let mut control =
    Outbound::with_limits(wire.clone(), Strings("s"), TcpMagic::DEFAULT, responder.uid(), FrameLimits::new(limit, 0));

  a.association.pull();
  b.inbound
    .receive(&a.socket.drain(), &mut b.association, &mut b.sampling, &mut control, |event| match event {
      | InboundEvent::Delivered { .. } => panic!("the request is a control message"),
      | InboundEvent::Refused { .. } => {},
      | InboundEvent::Dropped(error) => panic!("the request decodes: {error:?}"),
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
    })
    .expect("well-formed request");
  assert_eq!(b.association.state().peer_uid(), Some(requester.uid()));
  assert!(wire.drain().is_empty());
  assert_eq!(control.connection().dropped_messages(), 1);
  assert_eq!(a.association.phase(), HandshakePhase::Waiting);
  assert_eq!(a.association.state().peer_uid(), None);

  let next = ControlCodec::frame(99, "s", responder.uid(), b"ok").expect("encodable user message");
  assert!(next.len() - FrameLength::WIDTH <= limit as usize);
  control.push(OutboundItem::User(OutboundEnvelope::new("ok".into())));
  assert_eq!(wire.drain(), framed(StreamId::Control, &[&next]));
  assert_eq!(control.connection().dropped_messages(), 1);
}

#[test]
fn a_different_remote_with_the_local_uid_completes_and_can_repeat_the_handshake() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2552), 11);
  let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "127.0.0.1", 2553), 11);
  let mut system = System::new(local.clone(), peer.address().clone());
  let request = ControlCodec::encode(
    &HandshakeMessage::Request(HandshakeReq::new(peer.clone(), local.address().clone())),
    peer.uid(),
  )
  .expect("encodable request");

  system.receive(&framed(StreamId::Control, &[&request]));
  assert_eq!(system.association.state().peer_uid(), Some(peer.uid()));
  assert!(!system.socket.drain().is_empty());
  system.receive(&request);
  assert_eq!(system.association.state().peer_uid(), Some(peer.uid()));
  assert!(!system.socket.drain().is_empty());
  let user = ControlCodec::frame(99, "s", peer.uid(), b"from registered peer").expect("encodable message");
  system.receive(&user);
  assert_eq!(system.delivered, ["from registered peer"]);
}

#[test]
fn transport_settings_probe_liveness_on_the_control_lane_only() {
  // Pekko v2.0.0 reference.conf:994,997,1002,1025 and ArteryTransport.scala:849-880.
  let defaults = HandshakeTransportSettings::DEFAULT;
  assert_eq!(defaults.quarantine_idle_outbound_after, Duration::from_secs(6 * 60 * 60));
  assert_eq!(defaults.lane(StreamId::Control).liveness_probe_interval, Some(Duration::from_secs(2160)));
  assert_eq!(defaults.control_lane(), defaults.lane(StreamId::Control));
  for stream in [StreamId::Ordinary, StreamId::Large] {
    assert_eq!(defaults.lane(stream).liveness_probe_interval, None, "{stream:?} passes Duration.Undefined");
  }
  // (QuarantineIdleOutboundAfter / 10).max(HandshakeRetryInterval)
  let slow_retry = HandshakeTransportSettings { handshake_retry_interval: Duration::from_secs(3000), ..defaults };
  assert_eq!(slow_retry.lane(StreamId::Control).liveness_probe_interval, Some(Duration::from_secs(3000)));
  let fractional = HandshakeTransportSettings {
    quarantine_idle_outbound_after: Duration::from_nanos(19),
    handshake_retry_interval: Duration::ZERO,
    ..defaults
  };
  assert_eq!(fractional.liveness_probe_interval(), Duration::from_nanos(1));
  let longest = HandshakeTransportSettings { handshake_retry_interval: Duration::MAX, ..defaults };
  assert_eq!(longest.liveness_probe_interval(), Duration::MAX);
}

fn association(
  local: &UniqueAddress,
  remote: &UniqueAddress,
  state: AssociationState,
) -> ArteryAssociation<OutboundEnvelope<String>, Outbound, NoTimers, Epoch> {
  let outbound = Outbound::new(Socket::default(), Strings("s"), TcpMagic::DEFAULT, local.uid());
  ArteryAssociation::new(
    local.clone(),
    remote.address().clone(),
    HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
    state,
    outbound,
    NoTimers,
    Epoch,
  )
}

#[test]
fn a_retired_uid_handshake_completes_and_replies_while_dropping_user_messages() {
  // Pekko v2.0.0 ArteryTransport.scala:211-221, Association.scala:289-330, Handshake.scala:282-289,
  // InboundQuarantineCheck.scala:43-76: quarantine keeps uniqueRemoteAddress, completeHandshake
  // does not reject quarantined UIDs (so HandshakeReq still gets HandshakeRsp and a late
  // HandshakeRsp replaces peer_uid via newIncarnation), while user messages from retired UIDs
  // remain dropped.
  let old = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let replacement = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 3);
  let local = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut association = association(&local, &old, AssociationState::with_peer(old.uid()));
  association.quarantine_peer();
  assert_eq!(association.state().peer_uid(), Some(old.uid()));
  assert!(association.state().retired().contains(&old.uid()));

  assert!(association
    .receive_handshake(HandshakeMessage::Request(HandshakeReq::new(old.clone(), local.address().clone())), true));
  assert!(association.complete_handshake().is_some(), "quarantined UID HandshakeReq still receives HandshakeRsp");
  assert!(association.in_callback());
  association.finish_callback();
  assert!(!association.admit_user(old.uid()), "user messages from quarantined UID remain dropped");

  assert!(association.receive_handshake(HandshakeMessage::Response(HandshakeRsp::new(replacement.clone())), true));
  assert_eq!(association.complete_handshake(), None);
  association.finish_callback();
  assert_eq!(association.state().peer_uid(), Some(replacement.uid()));
  assert!(association.admit_user(replacement.uid()));

  assert!(association.receive_handshake(HandshakeMessage::Response(HandshakeRsp::new(old.clone())), true));
  assert_eq!(association.complete_handshake(), None);
  association.finish_callback();
  assert_eq!(association.state().peer_uid(), Some(old.uid()), "late HandshakeRsp registers old UID as new incarnation");
  assert!(association.state().retired().contains(&old.uid()), "quarantine record is preserved");
  assert!(!association.admit_user(old.uid()), "user messages from quarantined UID remain dropped");
}

#[test]
fn a_handshake_is_admitted_while_the_lane_callback_runs() {
  // Pekko v2.0.0 Handshake.scala:232-287: InboundHandshake is a stage of its own, so the outbound
  // lane's completion callback does not hold back the next inbound handshake.
  let peer = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let local = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut association = association(&local, &peer, AssociationState::new());
  assert!(association.receive_handshake(HandshakeMessage::Response(HandshakeRsp::new(peer.clone())), true));
  assert_eq!(association.complete_handshake(), None);
  assert!(association.in_callback());
  let request = HandshakeMessage::Request(HandshakeReq::new(peer, local.address().clone()));
  assert!(association.receive_handshake(request, false), "admitted during the lane callback");
  assert!(association.complete_handshake().is_some(), "and answered");
}

#[test]
fn a_pull_during_completion_is_served_after_the_callback() {
  let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "127.0.0.1", 2553), 2);
  let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2552), 1);
  let mut association = association(&local, &peer, AssociationState::new());
  assert!(association.receive_handshake(HandshakeMessage::Response(HandshakeRsp::new(peer)), true));
  assert_eq!(association.complete_handshake(), None);
  let socket = association.outlet().connection().transport().clone();
  association.pull();
  assert!(association.has_demand());
  assert!(socket.drain().is_empty());
  association.finish_callback();
  assert_eq!(association.phase(), HandshakePhase::Completed);
  assert!(!association.has_demand());
  assert!(!socket.drain().is_empty());
}

/// Strings; `"partial"` writes some bytes and then fails, and `"panic"` writes some and panics.
struct FailsAfterWriting;

impl RemoteSerializerPort<String> for FailsAfterWriting {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    assert_ne!(message, "panic", "the serializer panics");
    if message == "partial" {
      Err(())
    } else {
      Ok(())
    }
  }

  fn deserialize(&self, _serializer: u32, _manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    String::from_utf8(bytes.to_vec()).ok().ok_or(())
  }
}

#[test]
fn bytes_of_a_failed_serialization_do_not_reach_the_next_frame() {
  // Pekko v2.0.0 Codecs.scala:185-209 releases the envelope of the failed message.
  let socket = Socket::default();
  let mut connection =
    OutboundConnection::new(socket.clone(), FailsAfterWriting, TcpMagic::DEFAULT, StreamId::Ordinary, 7);
  for message in ["first", "partial", "panic", "second"] {
    connection.push(OutboundItem::User(OutboundEnvelope::new(message.to_owned())));
  }
  assert_eq!(connection.dropped_messages(), 2);
  let mut framing = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], FrameLimits::DEFAULT);
  framing.offer(&socket.drain()).expect("well-formed frames");
  let mut payloads = Vec::new();
  while let Some(frame) = framing.poll_frame().expect("valid stream") {
    let (_, offset) = EnvelopeHeader::decode(frame.bytes).expect("a header");
    payloads.push(String::from_utf8(frame.bytes[offset..].to_vec()).expect("UTF-8"));
    framing.consume_frame().expect("the next frame parses");
  }
  assert_eq!(payloads, ["first", "second"]);
}

#[test]
fn messages_from_an_unknown_system_are_dropped() {
  let address_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let address_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut b = System::new(address_b, address_a.address().clone());
  let mut bytes = TcpMagic::DEFAULT.connection_header(StreamId::Control).to_vec();
  bytes.extend(ControlCodec::frame(99, "s", address_a.uid(), b"msg17").expect("a frame"));
  b.receive(&bytes);
  assert!(b.delivered.is_empty(), "no handshake completed with the sender");
}

#[test]
fn a_compression_ack_from_the_registered_peer_is_not_delivered_as_user_data() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2552), 11);
  let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "127.0.0.1", 2553), 22);
  let mut system = System::new(local.clone(), peer.address().clone());
  let request = ControlCodec::encode(
    &HandshakeMessage::Request(HandshakeReq::new(peer.clone(), local.address().clone())),
    peer.uid(),
  )
  .expect("encodable request");
  system.receive(&framed(StreamId::Control, &[&request]));

  let mut payload = HandshakeRsp::new(peer.clone()).encode().expect("encodable peer address");
  payload.extend([0x10, 1]); // Field 2: tableVersion.
  let ack = ControlManifest::ActorRefAdvertisementAck;
  ControlPayload::check(ack, &payload).expect("valid compression acknowledgement");
  let manifest = char::from(ack.to_byte()).to_string();
  let frame =
    ControlCodec::frame(ControlManifest::ARTERY_SERIALIZER, &manifest, peer.uid(), &payload).expect("encodable frame");
  let user = ControlCodec::frame(99, "s", peer.uid(), b"after the acknowledgement").expect("encodable message");
  system.receive(&[frame, user].concat());
  assert_eq!(system.delivered, ["after the acknowledgement"]);
}

#[test]
fn dispatches_the_complete_frame_before_rejecting_the_next_length() {
  let a = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1), 1);
  let b = UniqueAddress::new(Address::with_host_port("pekko", "b", "i", 2), 2);
  let request = HandshakeMessage::Request(HandshakeReq::new(a.clone(), b.address().clone()));
  let frame = ControlCodec::encode(&request, a.uid()).expect("encodable handshake request");
  let invalid_length = (FrameLimits::DEFAULT.limit_for(StreamId::Control) + 1).to_le_bytes();

  // Pekko v2.0.0 ByteStringParser.scala:66-80 emits a frame before parsing the next one.
  for split in [true, false] {
    let mut system = System::new(b.clone(), a.address().clone());
    let mut bytes = TcpMagic::DEFAULT.connection_header(StreamId::Control).to_vec();
    bytes.extend_from_slice(&frame);
    if split {
      system.receive(&bytes);
      bytes.clear();
    }
    bytes.extend_from_slice(&invalid_length);
    let received = system.inbound.receive(
      &bytes,
      &mut system.association,
      &mut system.sampling,
      OwnControlLane,
      |event| match event {
        | InboundEvent::Delivered { .. } => panic!("handshake is not a user message"),
        | InboundEvent::Refused { .. } => {},
        | InboundEvent::Dropped(error) => panic!("the envelope decodes: {error:?}"),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      },
    );
    assert_eq!(received, Err(ConnectionError::Framing(FramingError::FrameLength(FrameLengthError::TooLarge))));
    assert_eq!(system.association.state().peer_uid(), Some(a.uid()), "split={split}");
  }
}

fn framed(stream: StreamId, parts: &[&[u8]]) -> Vec<u8> {
  let mut bytes = TcpMagic::DEFAULT.connection_header(stream).to_vec();
  parts.iter().for_each(|part| bytes.extend_from_slice(part));
  bytes
}

#[test]
fn a_declared_length_alone_holds_no_body_and_a_zero_length_frame_is_empty() {
  // Pekko v2.0.0 TcpFraming.scala:118-131 takes the body only after the length; 0 is within range.
  let limits = FrameLimits::new(16, 32);
  let mut at_limit = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], limits);
  at_limit.offer(&framed(StreamId::Ordinary, &[&16_u32.to_le_bytes()])).expect("the limit is accepted");
  assert_eq!(at_limit.phase(), FramingPhase::Body);
  assert_eq!(at_limit.frame().map(|frame| (frame.declared, frame.received)), Some((16, 0)));

  let mut empty = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], limits);
  empty.offer(&framed(StreamId::Ordinary, &[&0_u32.to_le_bytes()])).expect("an empty frame is accepted");
  assert_eq!(empty.phase(), FramingPhase::Ready);
  assert_eq!(empty.poll_frame().unwrap().map(|frame| frame.bytes.len()), Some(0));
}

#[test]
fn a_partial_frame_behind_a_complete_one_is_truncated_after_end_of_input() {
  // Pekko v2.0.0 ByteStringParser.scala:66-80 emits the complete frame; TcpFraming.scala:115-116
  // fails the truncated final frame.
  let mut framing = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], FrameLimits::new(16, 32));
  framing
    .offer(&framed(StreamId::Control, &[&2_u32.to_le_bytes(), b"ok", &4_u32.to_le_bytes(), b"ab"]))
    .expect("the first frame is ready");
  assert_eq!(framing.end_of_input(), Ok(()));
  assert_eq!(framing.poll_frame().unwrap().map(|frame| frame.bytes), Some(b"ok".as_slice()));
  assert_eq!(framing.consume_frame(), Err(FramingError::Truncated));
}

#[test]
fn complete_frames_are_delivered_in_order_when_input_ends_before_delivery() {
  let mut decoder = TcpFramingDecoder::new(&[TcpMagic::DEFAULT], FrameLimits::new(16, 32));
  let bytes = framed(StreamId::Control, &[&1_u32.to_le_bytes(), b"a", &2_u32.to_le_bytes(), b"bb"]);
  assert_eq!(decoder.offer(&bytes), Ok(ChunkOutcome::Accepted));
  assert_eq!(decoder.phase(), FramingPhase::Ready);
  assert_eq!(decoder.end_of_input(), Ok(()));
  assert_eq!(decoder.phase(), FramingPhase::Ready);
  assert_eq!(decoder.poll_frame().unwrap().map(|frame| frame.bytes), Some(b"a".as_slice()));
  assert_eq!(decoder.consume_frame(), Ok(()));
  assert_eq!(decoder.phase(), FramingPhase::Ready);
  assert_eq!(decoder.poll_frame().unwrap().map(|frame| frame.bytes), Some(b"bb".as_slice()));
  assert_eq!(decoder.consume_frame(), Ok(()));
  assert_eq!(decoder.phase(), FramingPhase::Closed);
  assert_eq!(decoder.poll_frame(), Ok(None));
}

#[test]
fn an_unknown_lane_fails_only_when_the_first_complete_frame_is_routed() {
  let new_decoder = || TcpFramingDecoder::new(&[TcpMagic::DEFAULT], FrameLimits::new(16, 32));

  let mut header_only = new_decoder();
  header_only.offer(b"PEKK\x04").expect("the header is accepted");
  assert_eq!(header_only.stream(), Some(4));
  assert_eq!(header_only.phase(), FramingPhase::Length);
  assert!(header_only.poll_frame().unwrap().is_none());
  assert_eq!(header_only.end_of_input(), Ok(()));
  assert_eq!(header_only.phase(), FramingPhase::Closed);

  let mut truncated = new_decoder();
  truncated.offer(b"PEKK\x04\x02\0\0\0a").expect("the partial frame is accepted");
  assert_eq!(truncated.end_of_input(), Err(FramingError::Truncated));

  let mut complete = new_decoder();
  complete.offer(b"PEKK\x04\x02\0\0\0ab").expect("the complete frame is buffered");
  assert_eq!(complete.phase(), FramingPhase::Ready);
  assert_eq!(complete.poll_frame().unwrap_err(), FramingError::UnknownStream(4));
  assert_eq!(complete.phase(), FramingPhase::Failed);
}

#[test]
fn inbound_connection_reports_eof_and_routing_failures_separately() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2552), 1);
  let peer = Address::with_host_port("pekko", "peer", "127.0.0.1", 2553);
  let mut header_only = System::new(local.clone(), peer.clone());
  assert_eq!(header_only.try_receive(b"PEKK\x04"), Ok(()));
  assert_eq!(header_only.inbound.end_of_input(), Ok(()));

  let mut partial = System::new(local.clone(), peer.clone());
  assert_eq!(partial.try_receive(b"PEKK\x04\x02\0\0\0a"), Ok(()));
  assert_eq!(partial.inbound.end_of_input(), Err(ConnectionError::Framing(FramingError::Truncated)));
  assert!(partial.delivered.is_empty());

  let mut complete = System::new(local, peer);
  assert_eq!(complete.try_receive(b"PEKK\x04\x02\0\0\0a"), Ok(()));
  assert_eq!(complete.try_receive(b"b"), Err(ConnectionError::Framing(FramingError::UnknownStream(4))));
  assert!(complete.delivered.is_empty());
}

#[test]
fn malformed_envelope_and_control_bytes_are_rejected_without_panicking() {
  // A metadata width of u32::MAX reads as a negative Java int and points past the input.
  let mut header = EnvelopeHeader {
    version: FixedHeader::HIGHEST_VERSION,
    actor_ref_table_version: 0,
    manifest_table_version: 0,
    origin_uid: 1,
    serializer: 99,
    sender: None,
    recipient: None,
    manifest: HeaderRef::Literal("m"),
    metadata: Some(vec![1, 2, 3]),
  };
  let mut huge_metadata = Vec::new();
  header.encode(&mut huge_metadata).expect("encodable");
  huge_metadata[FixedHeader::WIDTH..FixedHeader::WIDTH + 4].copy_from_slice(&u32::MAX.to_le_bytes());
  assert_eq!(EnvelopeHeader::decode(&huge_metadata), Err(EnvelopeError::TruncatedSection));
  header.metadata = Some(Vec::new());
  let mut short_metadata = Vec::new();
  header.encode(&mut short_metadata).expect("encodable");
  assert_eq!(EnvelopeHeader::decode(&short_metadata[..FixedHeader::WIDTH + 2]), Err(EnvelopeError::TruncatedSection));

  // A length-delimited field whose varint length exceeds the input.
  let huge_length = [0x0a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f];
  assert_eq!(
    ControlPayload::check(ControlManifest::HandshakeReq, &huge_length),
    Err(EnvelopeError::InvalidControlPayload)
  );
  assert_eq!(HandshakeReq::decode(&huge_length), Err(EnvelopeError::InvalidControlPayload));
  assert_eq!(HandshakeRsp::decode(&huge_length), Err(EnvelopeError::InvalidControlPayload));

  // A control envelope whose manifest names no control message.
  let mut unknown_manifest = ControlCodec::frame(ControlManifest::ARTERY_SERIALIZER, "z", 1, b"").expect("a frame");
  let mut decoder = EnvelopeDecoder::new();
  decoder.acquire(unknown_manifest.split_off(4)).expect("an idle decoder takes the buffer");
  assert_eq!(decoder.decode(), Err(EnvelopeError::InvalidControlPayload));
}

fn literal_frame(length: usize) -> Vec<u8> {
  ControlCodec::frame(99, &"s".repeat(length), 1, b"msg").expect("a literal up to 65535 bytes is written")
}

#[test]
fn literal_lengths_are_read_as_signed_shorts() {
  // Pekko v2.0.0 EnvelopeBufferPool.scala:528-536 reads with getShort, 547-558 writes up to 65535.
  let readable = literal_frame(32_767);
  let (header, _) = EnvelopeHeader::decode(&readable[4..]).expect("32767 is the longest readable literal");
  assert_eq!(header.manifest, HeaderRef::Literal("s".repeat(32_767).into()));
  let negative = literal_frame(32_768);
  assert_eq!(negative[4 + 28 + 4..4 + 28 + 6], [0x00, 0x80], "two empty literals, then the length");
  assert_eq!(EnvelopeHeader::decode(&negative[4..]), Err(EnvelopeError::InvalidLiteral));
}

fn handshake_request_with_port(from: &UniqueAddress, to: &UniqueAddress, port: u64) -> Vec<u8> {
  let address = protobuf(|writer| {
    writer.bytes::<1>(b"pekko");
    writer.bytes::<2>(b"sysA");
    writer.bytes::<3>(b"hostA");
    writer.varint::<4>(port);
  });
  protobuf(|writer| {
    writer.bytes::<1>(&protobuf(|unique| {
      unique.bytes::<1>(&address);
      unique.varint::<2>(from.uid());
    }));
    writer.bytes::<2>(&UniqueAddress::encode_address(to.address()).expect("a complete address"));
  })
}

#[test]
fn a_handshake_response_with_an_unknown_group_is_read() {
  // Generated protobuf-java code skips unknown fields, groups included (CodedInputStream.skipField).
  let from = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1001), 1);
  let mut message = HandshakeRsp::new(from.clone()).encode().expect("a response");
  message.extend([43, 8, 1, 44]);
  ControlPayload::check(ControlManifest::HandshakeRsp, &message).expect("the group is skipped");
  assert_eq!(HandshakeRsp::decode(&message), Ok(HandshakeRsp::new(from)));
}

#[test]
fn malformed_utf8_in_an_address_reads_as_the_replacement_character() {
  // The generated protobuf code of ArteryControlFormats reads strings with toStringUtf8.
  let address = protobuf(|writer| {
    writer.bytes::<1>(b"pekko");
    writer.bytes::<2>(b"sys\xffA");
    writer.bytes::<3>(b"hostA");
    writer.varint::<4>(1001);
  });
  assert_eq!(
    UniqueAddress::decode_address(&address),
    Ok(Address::with_host_port("pekko", "sys\u{fffd}A", "hostA", 1001))
  );
}

#[test]
fn an_absent_sender_and_recipient_are_empty_literals() {
  // Pekko v2.0.0 EnvelopeBufferPool.scala:500,510,524-526,547-548 writes null as the empty
  // literal and reads the empty sender and recipient back as null; the manifest stays a literal.
  let frame = ControlCodec::frame(99, "", 1, b"msg").expect("a frame");
  assert_eq!(frame[4 + 28..4 + 28 + 6], [0, 0, 0, 0, 0, 0]);
  let (header, _) = EnvelopeHeader::decode(&frame[4..]).expect("a header");
  assert_eq!((header.sender, header.recipient), (None, None));
  assert_eq!(header.manifest, HeaderRef::Literal("".into()));
}

#[test]
fn literal_bytes_widen_as_signed_java_bytes() {
  // Pekko v2.0.0 EnvelopeBufferPool.scala:537-542 reads each byte with `asInstanceOf[Char]`.
  let mut frame = ControlCodec::frame(99, "s", 1, b"msg").expect("a frame");
  let manifest_byte = 4 + 28 + 2 + 2 + 2;
  assert_eq!(frame[manifest_byte], b's');
  frame[manifest_byte] = 0xE9;
  let (header, _) = EnvelopeHeader::decode(&frame[4..]).expect("a non-ASCII byte is read");
  assert_eq!(header.manifest, HeaderRef::Literal("\u{ffe9}".into()));
}

#[test]
fn an_undecodable_envelope_is_dropped_and_the_next_frame_is_read() {
  // Pekko v2.0.0 Codecs.scala:420-425,560-564 drops the envelope that parseHeader rejects and pulls
  // the next one; only TcpFraming.scala:98,116,123-126 fails the connection.
  let a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let user = |text: &str| ControlCodec::frame(99, "s", a.uid(), text.as_bytes()).expect("a frame");
  let mut future_version = user("future");
  future_version[4] = FixedHeader::HIGHEST_VERSION + 1;
  let negative_literal = literal_frame(32_768);
  // Codecs.scala:671-711: the Deserializer drops a control message it cannot restore. The port
  // 65536 stands in for the environment difference that `Address` keeps the port as `u16`.
  let unrestorable =
    ControlCodec::frame(17, "d", a.uid(), &handshake_request_with_port(&a, &b, 65_536)).expect("a frame");
  for (broken, error) in [
    (future_version, EnvelopeError::Header(EnvelopeHeaderError::UnsupportedVersion)),
    (negative_literal, EnvelopeError::InvalidLiteral),
    (unrestorable, EnvelopeError::InvalidControlPayload),
    (user("panic"), EnvelopeError::InvalidUserPayload),
  ] {
    for split in [false, true] {
      let mut sender = System::new(a.clone(), b.address().clone());
      let mut receiver = System::new(b.clone(), a.address().clone());
      sender.association.pull();
      receiver.receive(&sender.socket.drain());
      let frames = [user("one"), broken.clone(), user("two")];
      if split {
        frames.iter().for_each(|frame| receiver.receive(frame));
      } else {
        receiver.receive(&frames.concat());
      }
      assert_eq!(receiver.delivered, ["one", "two"], "split={split}");
      assert_eq!(receiver.dropped, [error], "split={split}");
    }
  }
}

#[test]
fn control_messages_match_pekko_wire() {
  let a = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1), 1);
  let b = UniqueAddress::new(Address::with_host_port("pekko", "b", "i", 2), 2);
  // Pekko v2.0.0 ArteryControlFormats.proto:18-36,78-91 defines the field keys and types.
  // ArteryMessageSerializer.scala:34,37-38,299-321 selects the manifest and message.
  let request =
    b"\x0a\x13\x0a\x0f\x0a\x05pekko\x12\x01a\x1a\x01h\x20\x01\x10\x01\x12\x0f\x0a\x05pekko\x12\x01b\x1a\x01i\x20\x02";
  let response = b"\x0a\x13\x0a\x0f\x0a\x05pekko\x12\x01b\x1a\x01i\x20\x02\x10\x02";
  let quarantined_bytes = b"\x0a\x13\x0a\x0f\x0a\x05pekko\x12\x01a\x1a\x01h\x20\x01\x10\x01\x12\x13\x0a\x0f\x0a\x05pekko\x12\x01b\x1a\x01i\x20\x02\x10\x02";
  for (message, manifest, expected, origin) in [
    (HandshakeMessage::Request(HandshakeReq::new(a.clone(), b.address().clone())), "d", request.as_slice(), 1),
    (HandshakeMessage::Response(HandshakeRsp::new(b.clone())), "e", response.as_slice(), 2),
  ] {
    let encoded = ControlCodec::encode(&message, origin).expect("encodable handshake message");
    let envelope = &encoded[4..];
    assert_eq!(encoded[..4], (envelope.len() as u32).to_le_bytes());
    let (header, offset) = EnvelopeHeader::decode(envelope).expect("control header");
    assert_eq!(header.origin_uid, origin);
    assert_eq!(header.serializer, 17);
    assert_eq!(header.manifest, HeaderRef::Literal(manifest.into()));
    assert_eq!(&envelope[offset..], expected);
  }

  let notice = Quarantined::new(a.clone(), b.clone());
  let encoded = ControlCodec::encode_quarantined(&notice, a.uid()).expect("encodable Quarantined");
  let envelope = &encoded[4..];
  assert_eq!(encoded[..4], (envelope.len() as u32).to_le_bytes());
  let (header, offset) = EnvelopeHeader::decode(envelope).expect("quarantined header");
  assert_eq!((header.origin_uid, header.serializer), (a.uid(), 17));
  assert_eq!(header.manifest, HeaderRef::Literal("a".into()));
  assert_eq!(&envelope[offset..], quarantined_bytes.as_slice());
  assert_eq!(Quarantined::decode(&envelope[offset..]), Ok(notice.clone()));

  // Wire dispatch through ControlConnection -> InboundConnection publishes only on exact target match,
  // once the handshake of the sender is completed.
  let mut sender = System::new(a.clone(), b.address().clone());
  let mut receiver = System::new(b.clone(), a.address().clone());
  sender.association.pull();
  sender.association.outlet_mut().send_quarantined(&notice);
  sender
    .association
    .outlet_mut()
    .send_quarantined(&Quarantined::new(a.clone(), UniqueAddress::new(b.address().clone(), b.uid() + 1)));
  receiver.receive(&sender.socket.drain());
  assert!(receiver.dropped.is_empty());
  assert_eq!(receiver.quarantined, [ThisActorSystemQuarantinedEvent::new(b, a)]);
}

#[test]
fn control_messages_require_remote_endpoints() {
  let known = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1), 1);
  let local = Address::new("pekko", "b");
  let missing_port = Address::with_optional_host_port("pekko", "b", Some("i"), None);
  let missing_host = Address::with_optional_host_port("pekko", "b", None, Some(2));

  // Pekko v2.0.0 ArteryMessageSerializer.scala:326-336 requires both host and port.
  for message in [
    HandshakeMessage::Request(HandshakeReq::new(UniqueAddress::new(local, 2), known.address().clone())),
    HandshakeMessage::Request(HandshakeReq::new(known.clone(), missing_port)),
    HandshakeMessage::Response(HandshakeRsp::new(UniqueAddress::new(missing_host, 2))),
  ] {
    assert_eq!(ControlCodec::encode(&message, 1), Err(EnvelopeError::InvalidControlPayload));
  }
}

/// Strings whose manifest is the message itself; `"unserializable"` cannot be serialized.
struct ManifestIsMessage;

impl RemoteSerializerPort<String> for ManifestIsMessage {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(message))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    if message == "unserializable" {
      Err(())
    } else {
      Ok(())
    }
  }

  fn deserialize(&self, _serializer: u32, manifest: &str, _bytes: &[u8]) -> Result<String, ()> {
    Ok(manifest.to_owned())
  }
}

fn assert_dropped_then_next_sent(broken: &str) {
  let socket = Socket::default();
  let mut connection =
    OutboundConnection::new(socket.clone(), ManifestIsMessage, TcpMagic::DEFAULT, StreamId::Ordinary, 1);
  connection.push(OutboundItem::User(OutboundEnvelope::new(broken.to_owned())));
  connection.push(OutboundItem::User(OutboundEnvelope::new("next".to_owned())));
  assert!(!socket.closed.get());
  assert_eq!(connection.dropped_messages(), 1);
  let written = socket.drain();
  let header = TcpMagic::DEFAULT.connection_header(StreamId::Ordinary);
  assert_eq!(written[..header.len()], header);
  let frame_length = u32::from_le_bytes(written[header.len()..header.len() + 4].try_into().expect("a length")) as usize;
  assert_eq!(written.len(), header.len() + 4 + frame_length, "exactly one frame was written");
  let (decoded, _) = EnvelopeHeader::decode(&written[header.len() + 4..]).expect("the next message is framed");
  assert_eq!(decoded.manifest, HeaderRef::Literal("next".into()));
}

#[test]
fn outbound_drops_an_unencodable_message_and_sends_the_next() {
  // Pekko v2.0.0 Codecs.scala:175-209 drops a message that fails to serialize and pulls the next;
  // EnvelopeBufferPool.scala:547-550 rejects a literal longer than 65535.
  for broken in ["a".repeat(usize::from(u16::MAX) + 1), "unserializable".to_owned()] {
    assert_dropped_then_next_sent(&broken);
  }
}

#[test]
fn outbound_uses_the_lanes_frame_limit_without_counting_the_length_prefix() {
  let empty = ControlCodec::frame(99, "s", 11, b"").expect("encodable envelope");
  let empty_size = empty.len() - FrameLength::WIDTH;
  let limits = FrameLimits::new((empty_size + 2) as u32, (empty_size + 4) as u32);
  for (stream, max_payload) in [(StreamId::Control, 2), (StreamId::Ordinary, 2), (StreamId::Large, 4)] {
    let socket = Socket::default();
    let mut outbound =
      OutboundConnection::with_limits(socket.clone(), Strings("s"), TcpMagic::DEFAULT, stream, 11, limits);
    outbound.push(OutboundItem::User(OutboundEnvelope::new("x".repeat(max_payload + 1))));
    assert_eq!(outbound.dropped_messages(), 1);
    assert!(socket.drain().is_empty());

    outbound.push(OutboundItem::User(OutboundEnvelope::new("y".repeat(max_payload))));
    let expected = ControlCodec::frame(99, "s", 11, &vec![b'y'; max_payload]).expect("encodable envelope");
    assert_eq!(socket.drain(), framed(stream, &[&expected]));
    assert_eq!(outbound.dropped_messages(), 1);
  }
}

#[test]
fn a_non_ascii_literal_is_dropped_as_an_environment_difference() {
  // With Pekko v2.0.0 over Artery TCP, the receiving serializer saw U+003F or U+FFE9 for
  // the manifest "é". Both runs delivered "next" unchanged. Owner decision 3145 e59548
  // retains the Rust write-side rejection and delivery of the next message on that connection.
  assert_dropped_then_next_sent("é");
}

/// The envelope that arrives when `envelope` is sent over a connected ordinary stream.
fn delivered_paths(envelope: OutboundEnvelope<String>) -> (Option<String>, Option<String>) {
  let address = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let mut b = System::new(
    UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2),
    address.address().clone(),
  );
  let socket = Socket::default();
  let mut lane = OutboundConnection::new(socket.clone(), Strings("s"), TcpMagic::DEFAULT, StreamId::Ordinary, 1);
  lane.push(OutboundItem::HandshakeReq(HandshakeReq::new(address, b.association.local().address().clone())));
  lane.push(OutboundItem::User(envelope));
  let mut paths = Vec::new();
  InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], Strings("s"))
    .receive(&socket.drain(), &mut b.association, &mut b.sampling, OwnControlLane, |event| match event {
      | InboundEvent::Delivered { envelope, .. } => {
        paths.push((envelope.sender().map(str::to_owned), envelope.recipient().map(str::to_owned)))
      },
      | InboundEvent::Refused { .. } => {},
      | InboundEvent::Dropped(error) => panic!("the frame decodes: {error:?}"),
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
    })
    .expect("well-formed framing");
  assert_eq!(paths.len(), 1);
  paths.remove(0)
}

#[test]
fn a_user_message_carries_the_paths_of_its_sender_and_recipient() {
  let (a, b) = ("pekko://sysA@hostA:1001/user/a#1", "pekko://sysB@hostB:1002/user/b#2");
  for (sender, recipient) in [(Some(a), Some(b)), (None, Some(b)), (Some(a), None), (None, None)] {
    let mut envelope = OutboundEnvelope::new("m".to_owned());
    if let Some(path) = sender {
      envelope = envelope.with_sender(path.into());
    }
    if let Some(path) = recipient {
      envelope = envelope.with_recipient(path.into());
    }
    assert_eq!(delivered_paths(envelope), (sender.map(str::to_owned), recipient.map(str::to_owned)));
  }
}

#[test]
fn a_path_too_long_for_the_frame_drops_only_its_message() {
  let long = "a".repeat(usize::from(u16::MAX) + 1);
  let message = || OutboundEnvelope::new("m".to_owned());
  for broken in [message().with_sender(long.as_str().into()), message().with_recipient(long.as_str().into())] {
    let socket = Socket::default();
    let mut lane = OutboundConnection::new(socket.clone(), Strings("s"), TcpMagic::DEFAULT, StreamId::Ordinary, 1);
    lane.push(OutboundItem::User(broken));
    assert_eq!((lane.dropped_messages(), socket.drain()), (1, Vec::new()));
    lane.push(OutboundItem::User(message()));
    assert_eq!(lane.dropped_messages(), 1);
    assert!(!socket.drain().is_empty());
  }
}
