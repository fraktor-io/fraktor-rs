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

//! 1:1 MBT replay of `crates/remote/kernel/specs/remote_inbound_connection.qnt` against
//! `InboundConnection`, `ArteryAssociation`, and `ControlConnection` (#108).

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::{cell::RefCell, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  connection::{ControlConnection, InboundConnection, OutboundConnection},
  control::{ControlCodec, HandshakeReq, ProtoWriter, UniqueAddress},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef, OutboundEnvelope},
  handshake::{ArteryAssociation, AssociationState, HandshakeMessage, HandshakeTransportSettings},
};
use fraktor_remote_kernel_domain::{
  envelope_header::{EnvelopeHeaderError, FixedHeader},
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort, RemoteTransportPort, TimerKey};
use serde::Deserialize;
use support::{call, load, mismatch};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Connection {
  closed: bool,
  peer_known: bool,
  delivered: usize,
  dropped: usize,
  replies: Vec<u8>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct State {
  conn: Connection,
}

#[derive(Clone, Default)]
struct Wire(Rc<RefCell<Vec<u8>>>);

impl RemoteTransportPort for Wire {
  fn write(&mut self, bytes: &[u8]) {
    self.0.borrow_mut().extend_from_slice(bytes);
  }

  fn close(&mut self) {}
}

impl Wire {
  fn reply_lanes(&self) -> Vec<u8> {
    let raw = self.0.borrow();
    let mut bytes = raw.as_slice();
    let mut active_lane = None;
    let mut lanes = Vec::new();
    while !bytes.is_empty() {
      if let Some(header) = bytes.strip_prefix(b"PEKK") {
        let (&lane, rest) = header.split_first().expect("connection header includes lane");
        active_lane = Some(lane);
        bytes = rest;
      } else {
        let (prefix, body) = bytes.split_at(FrameLength::WIDTH);
        let length = u32::from_le_bytes(prefix.try_into().expect("length prefix")) as usize;
        let (envelope, rest) = body.split_at(length);
        let (header, _) = EnvelopeHeader::decode(envelope).expect("valid reply envelope");
        assert_eq!(header.serializer, 17, "reply is an Artery control message");
        lanes.push(active_lane.expect("connection header preceded reply"));
        bytes = rest;
      }
    }
    lanes
  }
}

struct NoTimers;

impl RemoteTimerPort for NoTimers {
  fn schedule_once(&mut self, _: TimerKey, _: Duration) {}

  fn schedule_with_fixed_delay(&mut self, _: TimerKey, _: Duration) {}

  fn cancel(&mut self, _: TimerKey) {}
}

struct Epoch;

impl RemoteClockPort for Epoch {
  fn now_nanos(&self) -> u64 {
    0
  }
}

fn stream_from_arg(arg: &str) -> StreamId {
  match arg {
    | "controlStream" | "1" => StreamId::Control,
    | "ordinaryStream" | "2" => StreamId::Ordinary,
    | "largeStream" | "3" => StreamId::Large,
    | other => panic!("unexpected stream argument {other}"),
  }
}

fn lane_header(stream: StreamId) -> [u8; 5] {
  [b'P', b'E', b'K', b'K', stream.to_byte()]
}

fn bad_control_frame(peer: &UniqueAddress, local: &UniqueAddress) -> Vec<u8> {
  let mut address = ProtoWriter::new();
  address.bytes::<1>(b"pekko");
  address.bytes::<2>(b"sysA");
  address.bytes::<3>(b"hostA");
  address.varint::<4>(65_536);
  let mut unique = ProtoWriter::new();
  unique.bytes::<1>(&address.finish());
  unique.varint::<2>(peer.uid());
  let mut payload = ProtoWriter::new();
  payload.bytes::<1>(&unique.finish());
  payload.bytes::<2>(&UniqueAddress::encode_address(local.address()).expect("complete address"));
  ControlCodec::frame(17, "d", peer.uid(), &payload.finish()).expect("valid control frame")
}

struct Harness {
  peer: UniqueAddress,
  local: UniqueAddress,
  association:
    ArteryAssociation<OutboundEnvelope<String>, OutboundConnection<String, Wire, TextSerializer>, NoTimers, Epoch>,
  control_outbound: ControlConnection<String, Wire, TextSerializer>,
  control_wire: Wire,
  ordinary_wire: Wire,
  inbound: InboundConnection<TextSerializer>,
  serializer: TextSerializer,
  active_lane: Option<StreamId>,
  closed: bool,
  delivered: usize,
  dropped: Vec<EnvelopeError>,
}

impl Harness {
  fn new() -> Self {
    let peer = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
    let local = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
    let ordinary_wire = Wire::default();
    let ordinary = OutboundConnection::new(
      ordinary_wire.clone(),
      TextSerializer::default(),
      TcpMagic::DEFAULT,
      StreamId::Ordinary,
      local.uid(),
    );
    let association = ArteryAssociation::new(
      local.clone(),
      peer.address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      AssociationState::new(),
      ordinary,
      NoTimers,
      Epoch,
    );
    let control_wire = Wire::default();
    let control_outbound =
      ControlConnection::new(control_wire.clone(), TextSerializer::default(), TcpMagic::DEFAULT, local.uid());
    let serializer = TextSerializer::default();
    let inbound =
      InboundConnection::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], FrameLimits::DEFAULT, serializer.clone());
    Self {
      peer,
      local,
      association,
      control_outbound,
      control_wire,
      ordinary_wire,
      inbound,
      serializer,
      active_lane: None,
      closed: false,
      delivered: 0,
      dropped: Vec::new(),
    }
  }

  fn feed(&mut self, bytes: &[u8]) {
    let (delivered, dropped) = (&mut self.delivered, &mut self.dropped);
    let result = self.inbound.receive(
      bytes,
      &mut self.association,
      &mut self.control_outbound,
      |_, _| *delivered += 1,
      |error| dropped.push(error),
    );
    if result.is_err() {
      self.closed = true;
    }
  }

  fn ensure_lane(&mut self, lane: StreamId) {
    if self.active_lane != Some(lane) {
      self.inbound =
        InboundConnection::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], FrameLimits::DEFAULT, self.serializer.clone());
      self.active_lane = Some(lane);
      self.feed(&lane_header(lane));
    }
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(),
      | "receiveHandshake" | "receiveHandshakeWith" => {
        let lane = stream_from_arg(args[0]);
        self.ensure_lane(lane);
        let req = HandshakeMessage::Request(HandshakeReq::new(self.peer.clone(), self.local.address().clone()));
        let frame = ControlCodec::encode(&req, self.peer.uid()).expect("encodable HandshakeReq");
        self.feed(&frame);
        assert!(self.ordinary_wire.0.borrow().is_empty(), "handshake replies must never go out on the ordinary lane");
      },
      | "receiveUser" | "receiveUserWith" => {
        let literal_len: usize = args[0].parse().expect("literal length");
        let frame = ControlCodec::frame(99, &"s".repeat(literal_len), self.peer.uid(), b"msg").expect("valid frame");
        self.feed(&frame);
      },
      | "receiveBadEnvelope" | "receiveBadEnvelopeWith" => {
        let before = self.dropped.len();
        let (frame, expected_error) = match args[0] {
          | "badHeader" | "1" => {
            let mut frame = ControlCodec::frame(99, "bad", self.peer.uid(), b"msg").expect("valid frame");
            frame[4] = FixedHeader::HIGHEST_VERSION + 1;
            (frame, EnvelopeError::Header(EnvelopeHeaderError::UnsupportedVersion))
          },
          | "badControl" | "2" => (bad_control_frame(&self.peer, &self.local), EnvelopeError::InvalidControlPayload),
          | other => panic!("unexpected bad-envelope kind {other}"),
        };
        self.feed(&frame);
        assert_eq!(self.dropped.get(before), Some(&expected_error), "unexpected decode error for {}", args[0]);
      },
      | "receiveBadFraming" => {
        let lane = self.active_lane.unwrap_or(StreamId::Control);
        let oversize = FrameLimits::DEFAULT.limit_for(lane) + 1;
        self.feed(&oversize.to_le_bytes());
      },
      | "endOfInput" => {
        let mid_frame = args[0] == "true";
        if mid_frame {
          self.feed(&[0x10, 0x00]);
        }
        let result = self.inbound.end_of_input();
        assert_eq!(result.is_err(), mid_frame, "end_of_input(mid_frame={mid_frame})");
        self.closed = true;
      },
      | other => panic!("unexpected Quint action {other}"),
    }
    State {
      conn: Connection {
        closed: self.closed,
        peer_known: self.association.state().peer_uid() == Some(self.peer.uid()),
        delivered: self.delivered,
        dropped: self.dropped.len(),
        replies: self.control_wire.reply_lanes(),
      },
    }
  }
}

#[test]
fn inbound_connection_runs_replay() {
  for (run, rows) in load::<State>(include_str!("remote_inbound_connection_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn inbound_connection_rejects_each_mutant() {
  for (fixture, run, broken) in [
    (
      include_str!("remote_inbound_connection_disconnect_on_decode_failure_traces.json"),
      "bugDisconnectOnDecodeFailureTest",
      "receiveBadEnvelopeWith(badHeader, false, true)",
    ),
    (
      include_str!("remote_inbound_connection_disconnect_on_control_decode_failure_traces.json"),
      "bugDisconnectOnControlDecodeFailureTest",
      "receiveBadEnvelopeWith(badControl, false, true)",
    ),
  ] {
    let traces = load::<State>(fixture);
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("disconnect mutant");
    assert_eq!((diff.step, diff.action.as_str()), (3, broken));
    assert_eq!((diff.actual.conn.closed, diff.expected.conn.closed), (false, true));
  }

  for (fixture, run) in [
    (include_str!("remote_inbound_connection_stop_reading_after_drop_traces.json"), "bugStopReadingAfterDropTest"),
    (
      include_str!("remote_inbound_connection_stop_reading_after_control_drop_traces.json"),
      "bugStopReadingAfterControlDropTest",
    ),
  ] {
    let traces = load::<State>(fixture);
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("stop reading mutant");
    assert_eq!((diff.step, diff.action.as_str()), (4, "receiveUser(3)"));
    assert_eq!((diff.actual.conn.delivered, diff.expected.conn.delivered), (2, 1));
  }

  let traces = load::<State>(include_str!("remote_inbound_connection_accept_unsigned_literal_length_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugAcceptUnsignedLiteralLengthTest"], |action| harness.apply(action))
    .expect("unsigned literal mutant");
  assert_eq!((diff.step, diff.action.as_str()), (2, "receiveUserWith(32768, false)"));
  assert_eq!((diff.actual.conn.delivered, diff.actual.conn.dropped), (0, 1));
  assert_eq!((diff.expected.conn.delivered, diff.expected.conn.dropped), (1, 0));

  let traces = load::<State>(include_str!("remote_inbound_connection_reply_on_request_lane_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugReplyOnRequestLaneTest"], |action| harness.apply(action)).expect("reply lane mutant");
  assert_eq!((diff.step, diff.action.as_str()), (1, "receiveHandshakeWith(ordinaryStream, false)"));
  assert_eq!((diff.actual.conn.replies, diff.expected.conn.replies), (vec![1], vec![2]));
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct DecodeCall {
  serializer: u32,
  manifest: String,
  bytes: Vec<u8>,
}

#[derive(Clone, Default)]
struct TextSerializer(Rc<RefCell<Vec<DecodeCall>>>);

impl RemoteSerializerPort<String> for TextSerializer {
  type Error = ();

  fn identifier(&self, _: &String) -> u32 {
    99
  }

  fn manifest<'a>(&'a self, _: &'a String) -> &'a str {
    "s"
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Option<String> {
    self.0.borrow_mut().push(DecodeCall { serializer, manifest: manifest.to_owned(), bytes: bytes.to_vec() });
    if serializer != 99 || manifest.is_empty() || !manifest.bytes().all(|byte| byte == b's') {
      return None;
    }
    String::from_utf8(bytes.to_vec()).ok()
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Observation {
  calls: Vec<DecodeCall>,
  dropped: Vec<String>,
  delivered: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct DeliveryState {
  observation: Observation,
}

impl Harness {
  fn compressed_frame(&self, version: u8, index: u16) -> Vec<u8> {
    let header: EnvelopeHeader = EnvelopeHeader {
      version: FixedHeader::HIGHEST_VERSION,
      actor_ref_table_version: 0,
      manifest_table_version: version,
      origin_uid: self.peer.uid(),
      serializer: 99,
      sender: None,
      recipient: None,
      manifest: HeaderRef::Compressed(index),
      metadata: None,
    };
    let mut body = Vec::new();
    header.encode(&mut body).expect("compressed header");
    body.extend_from_slice(b"AB");
    let size = u32::try_from(body.len()).expect("frame size");
    [FrameLength::encode_header(size).as_slice(), &body].concat()
  }

  fn text_chunk(&mut self, action: &str) -> Vec<u8> {
    let (name, args) = call(action);
    let uid = self.peer.uid();
    let frame = |id, tag: &str, payload: &[u8]| ControlCodec::frame(id, tag, uid, payload).expect("user frame");
    match name {
      | "init" => {
        self.ensure_lane(StreamId::Ordinary);
        let request = HandshakeMessage::Request(HandshakeReq::new(self.peer.clone(), self.local.address().clone()));
        ControlCodec::encode(&request, uid).expect("handshake frame")
      },
      | "unadmitted" => ControlCodec::frame(99, "s", uid + 1, b"AB").expect("unknown sender"),
      | "first" | "duplicate" => frame(99, "s", b"AB"),
      | "invalidBytes" | "dispatchFailed" => frame(99, "s", &[255]),
      | "nextMessage" => frame(99, "s", b"C"),
      | "unknownId" => frame(100, "s", b"AB"),
      | "unknownManifest" => frame(99, "other", b"AB"),
      | "compressed" => self.compressed_frame(args[0].parse().expect("version"), args[1].parse().expect("index")),
      | "recoverInChunk" => [frame(99, "s", &[255]), frame(99, "s", b"C")].concat(),
      | other => panic!("unexpected delivery action {other}"),
    }
  }

  fn receive_text(&mut self, action: &str) -> DeliveryState {
    let bytes = self.text_chunk(action);
    let mut delivered = Vec::new();
    let mut dropped = Vec::new();
    self
      .inbound
      .receive(
        &bytes,
        &mut self.association,
        &mut self.control_outbound,
        |envelope, message| {
          assert_eq!(envelope.header().origin_uid, self.peer.uid(), "delivery origin");
          delivered.push(message);
        },
        |error| match error {
          | EnvelopeError::UnknownManifest => dropped.push("manifest".to_owned()),
          | EnvelopeError::InvalidUserPayload => dropped.push("payload".to_owned()),
          | other => panic!("unexpected envelope failure: {other:?}"),
        },
      )
      .expect("well-formed framing");
    assert_eq!(self.association.state().peer_uid(), Some(self.peer.uid()), "admitted sender");
    if action == "init" {
      let compression = self.association.compression_mut().expect("the handshake completed");
      let manifests = compression.manifests_mut().inbound_mut();
      let version = manifests.advertise(vec!["other".to_owned(), "s".to_owned()]).expect("initial advertisement");
      manifests.confirm(version);
    }
    let calls = self.serializer.0.take();
    DeliveryState { observation: Observation { calls, dropped, delivered } }
  }
}

#[test]
fn inbound_deserialization_replays() {
  for (run, rows) in load::<DeliveryState>(include_str!("remote_inbound_deserialization_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.receive_text(action)), None, "{run}");
  }
}

#[test]
fn inbound_deserialization_rejects_mutants() {
  let traces = load::<DeliveryState>(include_str!("remote_inbound_deserialization_mutants_traces.json"));
  for (run, step, action, drops, actual, expected) in [
    ("duplicateTest", 1, "duplicate", vec![], vec!["AB"], vec!["AB", "AB"]),
    ("dispatchFailedTest", 2, "dispatchFailed", vec!["payload"], vec![], vec!["AB"]),
  ] {
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.receive_text(action)).expect("delivery divergence");
    assert_eq!((diff.step, diff.action.as_str()), (step, action));
    assert_eq!(diff.actual.observation.delivered, actual, "{run} actual delivery");
    assert_eq!(diff.expected.observation.delivered, expected, "{run} mutant delivery");
    assert_eq!(diff.actual.observation.calls, diff.expected.observation.calls, "{run} serializer input");
    assert_eq!(diff.actual.observation.dropped, drops, "{run} decode result");
    assert_eq!(diff.expected.observation.dropped, drops, "{run} mutant result");
  }
}
