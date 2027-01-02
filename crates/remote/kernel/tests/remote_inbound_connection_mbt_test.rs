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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/remote_inbound_connection_contract.qnt` against
//! `InboundConnection`, `ArteryAssociation`, and `ControlConnection` (#108).

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::borrow::Cow;
use std::{cell::RefCell, rc::Rc, time::Duration};

use fraktor_actor_domain::actor::Address;
use fraktor_remote_domain::{
  envelope_header::{EnvelopeHeaderError, FixedHeader},
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_kernel::kernel::{
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OutboundConnection},
  control::{ControlCodec, HandshakeReq, ProtoWriter, UniqueAddress},
  envelope::{EnvelopeError, EnvelopeHeader, OutboundEnvelope},
  handshake::{ArteryAssociation, AssociationState, HandshakeMessage, HandshakeTransportSettings},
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
  sampling: InboundSampling<NoTimers, Epoch>,
  control_outbound: ControlConnection<String, Wire, TextSerializer>,
  control_wire: Wire,
  ordinary_wire: Wire,
  inbound: InboundConnection<String, TextSerializer>,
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
      TextSerializer,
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
    let control_outbound = ControlConnection::new(control_wire.clone(), TextSerializer, TcpMagic::DEFAULT, local.uid());
    let inbound = InboundConnection::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], FrameLimits::DEFAULT, TextSerializer);
    Self {
      peer,
      local,
      association,
      sampling: InboundSampling::new(NoTimers, Epoch),
      control_outbound,
      control_wire,
      ordinary_wire,
      inbound,
      active_lane: None,
      closed: false,
      delivered: 0,
      dropped: Vec::new(),
    }
  }

  fn feed(&mut self, bytes: &[u8]) {
    let (delivered, dropped) = (&mut self.delivered, &mut self.dropped);
    let result =
      self.inbound.receive(bytes, &mut self.association, &mut self.sampling, &mut self.control_outbound, |event| {
        match event {
          | InboundEvent::Delivered { .. } => *delivered += 1,
          | InboundEvent::Refused { .. } => {},
          | InboundEvent::Dropped(error) => dropped.push(error),
          | InboundEvent::System { .. } => panic!("no system message was sent"),
          | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
        }
      });
    if result.is_err() {
      self.closed = true;
    }
  }

  fn ensure_lane(&mut self, lane: StreamId) {
    if self.active_lane != Some(lane) {
      self.inbound =
        InboundConnection::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], FrameLimits::DEFAULT, TextSerializer);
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

#[derive(Clone, Copy)]
struct TextSerializer;

impl RemoteSerializerPort<String> for TextSerializer {
  type Error = ();

  fn identifier(&self, _: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, _: u32, _: &str, bytes: &[u8]) -> Result<String, ()> {
    String::from_utf8(bytes.to_vec()).ok().ok_or(())
  }
}
