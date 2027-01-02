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

//! The calls of remote instruments by the connections, for the messages of every stream, and the replay of
//! `specs/interface/remote_instrument_calls_contract.qnt` (#2590).

use std::{
  borrow::Cow,
  cell::RefCell,
  collections::BTreeSet,
  mem,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_remote_domain::{
  compression_table::TableVersion,
  envelope_header::{ControlManifest, FixedHeader},
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
  instrument_metadata::InstrumentId,
  system_message::{ReplyKind, SeqNo},
};
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, InboundSampling, TableKind},
  connection::{ControlConnection, InboundConnection, InboundEvent, InboundMessage, OutboundConnection},
  control::{ControlCodec, ControlPayload, HandshakeReq, UniqueAddress},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef, OutboundEnvelope},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeTransportSettings,
    OutboundItem,
  },
  instrument::{InstrumentError, InstrumentedMessage, RemoteInstrument, RemoteInstruments, RemoteMessage},
  quarantine::Quarantined,
  system_message::{SystemDeliveryMessage, SystemMessageEnvelope},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTransportPort};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

const SENDER: u64 = 7;
const RECEIVER: u64 = 8;
const FROM: &str = "pekko://a@localhost:2551/system/a";
const TO: &str = "pekko://b@localhost:2552/system/b";
const METADATA: &[u8] = b"!!!";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Kind {
  UserMessage,
  HandshakeReq,
  HandshakeRsp,
  Quarantined,
  Compression,
  SystemEnvelope,
  SystemReply,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Stream {
  Control,
  Ordinary,
  Large,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Origin {
  #[default]
  #[serde(rename = "UnknownOrigin")]
  Unknown,
  #[serde(rename = "KnownOrigin")]
  Known,
  #[serde(rename = "QuarantinedOrigin")]
  Quarantined,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Fault {
  #[serde(rename = "NoFault")]
  Nothing,
  Unserializable,
  NoRoom,
  Unreadable,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Hook {
  WriteMetadata,
  MessageSent,
  ReadMetadata,
  MessageReceived,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  #[default]
  NothingYet,
  Sent,
  NotSent,
  Handled,
  Refused,
  Rejected,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Call {
  hook: Hook,
  message: Kind,
}

/// A call with everything that the instrument was told.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Told {
  call: Call,
  recipient: Option<String>,
  sender: Option<String>,
  size: usize,
  time: Duration,
}

#[derive(Clone, Default)]
struct Probe {
  told: Arc<Mutex<Vec<Told>>>,
  /// The metadata that the instrument writes.
  metadata: Arc<Mutex<Vec<u8>>>,
}

impl Probe {
  fn take(&self) -> Vec<Told> {
    mem::take(&mut self.told.lock().expect("no instrument panicked"))
  }

  fn tell(&self, hook: Hook, message: &InstrumentedMessage<'_, String>, size: usize, time: Duration) {
    let kind = match message.message {
      | RemoteMessage::User(_) => Kind::UserMessage,
      | RemoteMessage::Handshake(HandshakeMessage::Request(_)) => Kind::HandshakeReq,
      | RemoteMessage::Handshake(HandshakeMessage::Response(_)) => Kind::HandshakeRsp,
      | RemoteMessage::Quarantined(_) => Kind::Quarantined,
      | RemoteMessage::Compression(_) => Kind::Compression,
      | RemoteMessage::System(SystemDeliveryMessage::Envelope { .. }) => Kind::SystemEnvelope,
      | RemoteMessage::System(SystemDeliveryMessage::Reply { .. }) => Kind::SystemReply,
    };
    self.told.lock().expect("no instrument panicked").push(Told {
      call: Call { hook, message: kind },
      recipient: message.recipient.map(str::to_owned),
      sender: message.sender.map(str::to_owned),
      size,
      time,
    });
  }

  fn instruments(&self) -> RemoteInstruments<String> {
    RemoteInstruments::new(vec![Box::new(self.clone())], Ticking::default(), |diagnostic| panic!("{diagnostic}"))
  }
}

impl RemoteInstrument<String> for Probe {
  fn identifier(&self) -> InstrumentId {
    InstrumentId::new(9).expect("an identifier")
  }

  fn serialization_timing_enabled(&self) -> bool {
    true
  }

  fn write_metadata(
    &mut self,
    message: &InstrumentedMessage<'_, String>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    write(&self.metadata.lock().expect("no instrument panicked"));
    self.tell(Hook::WriteMetadata, message, 0, Duration::ZERO);
    Ok(())
  }

  fn message_sent(
    &mut self,
    message: &InstrumentedMessage<'_, String>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError> {
    self.tell(Hook::MessageSent, message, size, time);
    Ok(())
  }

  fn read_metadata(&mut self, message: &InstrumentedMessage<'_, String>, frame: &[u8]) -> Result<(), InstrumentError> {
    assert!(frame.starts_with(METADATA), "the frame starts at the entry, got {frame:?}");
    self.tell(Hook::ReadMetadata, message, 0, Duration::ZERO);
    Ok(())
  }

  fn message_received(
    &mut self,
    message: &InstrumentedMessage<'_, String>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError> {
    self.tell(Hook::MessageReceived, message, size, time);
    Ok(())
  }
}

/// A clock that goes on by 5 ns whenever it is read.
#[derive(Default)]
struct Ticking(AtomicU64);

const TICK: Duration = Duration::from_nanos(5);

impl RemoteClockPort for Ticking {
  fn now_nanos(&self) -> u64 {
    self.0.fetch_add(5, Ordering::Relaxed)
  }
}

/// Texts, of which four fail.
struct Texts;

const UNSERIALIZABLE: &str = "unserializable";
const UNREADABLE: &str = "unreadable";
const PANICS_WHEN_WRITTEN: &str = "panics when written";
const PANICS_WHEN_READ: &str = "panics when read";

impl RemoteSerializerPort<String> for Texts {
  type Error = ();

  fn identifier(&self, _: &String) -> Result<u32, ()> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a String) -> Result<Cow<'a, str>, ()> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    assert_ne!(message, PANICS_WHEN_WRITTEN, "the serializer panics");
    if message == UNSERIALIZABLE {
      Err(())
    } else {
      Ok(())
    }
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    assert_eq!((serializer, manifest), (99, "s"));
    assert_ne!(bytes, PANICS_WHEN_READ.as_bytes(), "the serializer panics");
    String::from_utf8(bytes.to_vec()).ok().filter(|text| text != UNREADABLE).ok_or(())
  }
}

#[derive(Clone, Default)]
struct Socket(Rc<RefCell<Vec<u8>>>);

impl Socket {
  /// The written frame, without the header that opens the connection.
  fn frame(&self, stream: StreamId) -> Option<Vec<u8>> {
    let bytes = mem::take(&mut *self.0.borrow_mut());
    let header = TcpMagic::DEFAULT.connection_header(stream);
    Some(bytes.strip_prefix(header.as_slice()).unwrap_or(&bytes).to_vec()).filter(|frame| !frame.is_empty())
  }
}

impl RemoteTransportPort for Socket {
  fn write(&mut self, bytes: &[u8]) {
    self.0.borrow_mut().extend_from_slice(bytes);
  }

  fn close(&mut self) {}
}

struct Discard;

impl HandshakeOutlet<OutboundEnvelope<String>> for Discard {
  fn push(&mut self, _: OutboundItem<OutboundEnvelope<String>>) {}
}

fn address(uid: u64) -> UniqueAddress {
  let (name, port) = if uid == SENDER { ("a", 2551) } else { ("b", 2552) };
  UniqueAddress::new(Address::with_host_port("pekko", name, "localhost", port), uid)
}

type Control = ControlConnection<String, Socket, Texts>;

/// The inbound side of a system. Its replies go nowhere unless the caller names a control connection.
struct Receiver {
  association: ArteryAssociation<OutboundEnvelope<String>, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  inbound: [InboundConnection<String, Texts>; 3],
}

const STREAMS: [StreamId; 3] = [StreamId::Control, StreamId::Ordinary, StreamId::Large];

/// What a chunk led to: how it went, and the system message that was delivered.
type Received = (Outcome, Option<SystemDeliveryMessage<String>>);

impl Receiver {
  fn new(local: u64, peer: u64, probe: Option<&Probe>) -> Self {
    let clock = FakeClock::default();
    let mut receiver = Self {
      association: ArteryAssociation::new(
        address(local),
        address(peer).address().clone(),
        HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
        AssociationState::new(),
        Discard,
        FakeTimer::new(clock.clone()),
        clock.clone(),
      ),
      sampling: InboundSampling::new(FakeTimer::new(clock.clone()), clock),
      inbound: STREAMS.map(|_| {
        let connection = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], Texts);
        match probe {
          | Some(probe) => connection.with_instruments(probe.instruments()),
          | None => connection,
        }
      }),
    };
    for stream in STREAMS {
      receiver.receive(stream, &TcpMagic::DEFAULT.connection_header(stream), &mut control(&Socket::default()));
    }
    receiver
  }

  fn receive(&mut self, stream: StreamId, bytes: &[u8], replies: &mut Control) -> Received {
    let index = STREAMS.iter().position(|&known| known == stream).expect("one of the streams");
    let mut received = (Outcome::Handled, None);
    self.inbound[index]
      .receive(bytes, &mut self.association, &mut self.sampling, replies, |event| match event {
        | InboundEvent::Delivered { .. } | InboundEvent::ThisActorSystemQuarantined(_) => {},
        | InboundEvent::System { message, .. } => received.1 = Some(message),
        | InboundEvent::Refused { message, .. } => {
          assert!(!matches!(message, InboundMessage::User(text) if text.is_empty()), "the message is handed over");
          received.0 = Outcome::Refused;
        },
        | InboundEvent::Dropped(EnvelopeError::InvalidUserPayload) => received.0 = Outcome::Rejected,
        | InboundEvent::Dropped(error) => panic!("the frame decodes: {error:?}"),
      })
      .expect("well-formed framing");
    received
  }
}

fn control(socket: &Socket) -> Control {
  ControlConnection::new(socket.clone(), Texts, TcpMagic::DEFAULT, SENDER)
}

fn system(message: Kind, text: &str) -> SystemDeliveryMessage<String> {
  if message == Kind::SystemEnvelope {
    SystemDeliveryMessage::Envelope {
      envelope: SystemMessageEnvelope::new(SeqNo::new(3), text.to_owned()),
      ack_reply_to: address(SENDER),
    }
  } else {
    SystemDeliveryMessage::Reply { kind: ReplyKind::Nack, seq_no: SeqNo::new(4), from: address(SENDER) }
  }
}

/// Two systems. The one with `SENDER` writes one frame at a time to the other.
struct Systems {
  probe: Probe,
  socket: Socket,
  control: Control,
  ordinary: OutboundConnection<String, Socket, Texts>,
  large: OutboundConnection<String, Socket, Texts>,
  /// Answers the requests of the peer, so that a `HandshakeRsp` goes out.
  answering: Receiver,
  receiver: Receiver,
  wire: Option<(StreamId, Vec<u8>)>,
}

impl Systems {
  fn new() -> Self {
    let (probe, socket) = (Probe::default(), Socket::default());
    let lane = |stream| {
      OutboundConnection::new(socket.clone(), Texts, TcpMagic::DEFAULT, stream, SENDER)
        .with_instruments(probe.instruments())
    };
    Self {
      control: control(&socket).with_instruments(probe.instruments()),
      ordinary: lane(StreamId::Ordinary),
      large: lane(StreamId::Large),
      answering: Receiver::new(SENDER, RECEIVER, None),
      receiver: Receiver::new(RECEIVER, SENDER, Some(&probe)),
      wire: None,
      probe,
      socket,
    }
  }

  fn send(&mut self, message: Kind, stream: StreamId, fault: Fault, writes: bool) -> Outcome {
    let limit = FrameLimits::DEFAULT.limit_for(stream) as usize;
    *self.probe.metadata.lock().expect("no instrument panicked") = match (writes, fault) {
      | (false, _) => Vec::new(),
      // All that the fixed header, the length of the entries and the word of the entry leave.
      | (true, Fault::NoRoom) => vec![0; limit - FixedHeader::WIDTH - 8],
      | (true, _) => METADATA.to_vec(),
    };
    let text = match fault {
      | Fault::Unserializable => UNSERIALIZABLE,
      | Fault::Unreadable => UNREADABLE,
      | Fault::Nothing | Fault::NoRoom => "text",
    };
    match message {
      | Kind::UserMessage => {
        let envelope = OutboundEnvelope::new(text.to_owned()).with_sender(FROM.into()).with_recipient(TO.into());
        self.push(stream, OutboundItem::User(envelope));
      },
      | Kind::HandshakeReq => {
        let request = HandshakeReq::new(address(SENDER), address(RECEIVER).address().clone());
        self.push(stream, OutboundItem::HandshakeReq(request));
      },
      | Kind::HandshakeRsp => {
        let request = HandshakeReq::new(address(RECEIVER), address(SENDER).address().clone());
        let frame = ControlCodec::encode(&HandshakeMessage::Request(request), RECEIVER).expect("an encodable request");
        self.answering.receive(StreamId::Control, &frame, &mut self.control);
      },
      | Kind::Quarantined => self.control.send_quarantined(&Quarantined::new(address(SENDER), address(RECEIVER))),
      | Kind::Compression => {
        let version = TableVersion::from_wire(1).expect("a version");
        let ack = CompressionMessage::Ack { kind: TableKind::ActorRef, from: address(SENDER), version };
        self.control.send_compression(&ack);
      },
      | Kind::SystemEnvelope | Kind::SystemReply => {
        let envelope = OutboundEnvelope::new(system(message, text)).with_sender(FROM.into()).with_recipient(TO.into());
        let sent = self.control.send_system(&envelope);
        assert_eq!(sent, !self.socket.0.borrow().is_empty(), "`send_system` tells whether it was sent");
      },
    }
    self.wire = self.socket.frame(stream).map(|frame| (stream, frame));
    if self.wire.is_some() {
      Outcome::Sent
    } else {
      Outcome::NotSent
    }
  }

  fn push(&mut self, stream: StreamId, item: OutboundItem<OutboundEnvelope<String>>) {
    match stream {
      | StreamId::Control => self.control.push(item),
      | StreamId::Ordinary => self.ordinary.push(item),
      | StreamId::Large => self.large.push(item),
    }
  }

  fn receive(&mut self) -> Received {
    let (stream, frame) = self.wire.take().expect("a frame on the wire");
    self.receiver.receive(stream, &frame, &mut control(&Socket::default()))
  }

  /// Makes the sender known to the receiver.
  fn handshake(&mut self) {
    self.send(Kind::HandshakeReq, StreamId::Ordinary, Fault::Nothing, false);
    assert_eq!(self.receive(), (Outcome::Handled, None));
    self.probe.take();
  }
}

/// Every message with a stream that carries it.
const MESSAGES: [(Kind, StreamId); 10] = [
  (Kind::UserMessage, StreamId::Ordinary),
  (Kind::UserMessage, StreamId::Large),
  (Kind::HandshakeReq, StreamId::Control),
  (Kind::HandshakeReq, StreamId::Ordinary),
  (Kind::HandshakeReq, StreamId::Large),
  (Kind::HandshakeRsp, StreamId::Control),
  (Kind::Quarantined, StreamId::Control),
  (Kind::Compression, StreamId::Control),
  (Kind::SystemEnvelope, StreamId::Control),
  (Kind::SystemReply, StreamId::Control),
];

/// What the instrument is told for `message`: `size` and the time only after the serialization.
fn told(message: Kind, hook: Hook, size: usize) -> Told {
  let addressed = matches!(message, Kind::UserMessage | Kind::SystemEnvelope | Kind::SystemReply);
  let measured = matches!(hook, Hook::MessageSent | Hook::MessageReceived);
  Told {
    call: Call { hook, message },
    recipient: addressed.then(|| TO.to_owned()),
    sender: addressed.then(|| FROM.to_owned()),
    size: if measured { size } else { 0 },
    time: if measured { TICK } else { Duration::ZERO },
  }
}

// `MetadataCarryingSpec.scala:104-137`, for the messages of all streams: `Codecs.scala:153-162,675-692`.
#[test]
fn an_instrument_hears_of_every_message_on_both_sides() {
  for (message, stream) in MESSAGES {
    for writes in [true, false] {
      let mut systems = Systems::new();
      systems.handshake();
      assert_eq!(systems.send(message, stream, Fault::Nothing, writes), Outcome::Sent, "{message:?}");
      let frame = systems.wire.as_ref().expect("a frame on the wire").1.len();
      let size = frame - FrameLength::WIDTH;
      let sent = [Hook::WriteMetadata, Hook::MessageSent].map(|hook| told(message, hook, size));
      assert_eq!(systems.probe.take(), sent, "{message:?} on {stream:?}");
      assert_eq!(systems.receive().0, Outcome::Handled, "{message:?}");
      let hooks = [Hook::ReadMetadata, Hook::MessageReceived];
      let received: Vec<_> = hooks[usize::from(!writes)..].iter().map(|&hook| told(message, hook, size)).collect();
      assert_eq!(systems.probe.take(), received, "{message:?} on {stream:?}");
    }
  }
}

// `ArteryTransport.scala:961-969`: the deserializer stands in front of the checks of the origin.
#[test]
fn an_instrument_hears_of_a_message_whose_origin_is_refused() {
  let handshake = |message| matches!(message, Kind::HandshakeReq | Kind::HandshakeRsp);
  for quarantined in [false, true] {
    for (message, stream) in MESSAGES.into_iter().filter(|&(message, _)| !handshake(message)) {
      let mut systems = Systems::new();
      if quarantined {
        systems.handshake();
        systems.receiver.association.quarantine_peer();
      }
      systems.send(message, stream, Fault::Nothing, true);
      let size = systems.probe.take()[1].size;
      assert_eq!(systems.receive(), (Outcome::Refused, None), "{message:?}");
      let received = [Hook::ReadMetadata, Hook::MessageReceived].map(|hook| told(message, hook, size));
      assert_eq!(systems.probe.take(), received, "{message:?}");
    }
  }
}

// `Codecs.scala:185-209`: what overflows the buffer behind the metadata is dropped.
#[test]
fn a_message_without_room_behind_the_metadata_is_dropped() {
  for (message, stream) in MESSAGES {
    let mut systems = Systems::new();
    assert_eq!(systems.send(message, stream, Fault::NoRoom, true), Outcome::NotSent, "{message:?}");
    assert_eq!(systems.probe.take(), [told(message, Hook::WriteMetadata, 0)], "{message:?}");
    let dropped = match stream {
      | StreamId::Control => systems.control.connection().dropped_messages(),
      | StreamId::Ordinary => systems.ordinary.dropped_messages(),
      | StreamId::Large => systems.large.dropped_messages(),
    };
    assert_eq!(dropped, 1, "{message:?}");
    assert_eq!(systems.send(message, stream, Fault::Nothing, true), Outcome::Sent, "{message:?}");
  }
}

// `Codecs.scala:462-487,693-705`: the instruments stand behind the deserialization.
#[test]
fn an_instrument_does_not_hear_of_a_frame_that_nobody_can_read() {
  for (message, stream) in [(Kind::UserMessage, StreamId::Ordinary), (Kind::SystemEnvelope, StreamId::Control)] {
    let mut systems = Systems::new();
    systems.handshake();
    systems.send(message, stream, Fault::Unreadable, true);
    systems.probe.take();
    assert_eq!(systems.receive(), (Outcome::Rejected, None), "{message:?}");
    assert_eq!(systems.probe.take(), []);
  }
}

#[test]
fn a_connection_without_instruments_writes_no_metadata() {
  let frames = [false, true].map(|instrumented| {
    let socket = Socket::default();
    let mut lane = OutboundConnection::new(socket.clone(), Texts, TcpMagic::DEFAULT, StreamId::Ordinary, SENDER);
    if instrumented {
      lane = lane.with_instruments(Probe::default().instruments());
    }
    lane.push(OutboundItem::User(OutboundEnvelope::new("text".to_owned())));
    socket.frame(StreamId::Ordinary).expect("a frame")
  });
  assert_eq!(frames[0], frames[1], "an instrument that writes nothing leaves the frame alone");
  let (header, _) = EnvelopeHeader::decode(&frames[0][FrameLength::WIDTH..]).expect("a header");
  assert_eq!(header.metadata, None);
}

// `ArteryMessageSerializer.scala:259-297`, `ArteryControlFormats.proto:60-73`.
#[test]
fn a_system_message_and_its_reply_arrive_as_they_were_sent() {
  for (message, manifest) in [(Kind::SystemEnvelope, "j"), (Kind::SystemReply, "l")] {
    let mut systems = Systems::new();
    systems.handshake();
    systems.send(message, StreamId::Control, Fault::Nothing, false);
    let envelope = systems.wire.as_ref().expect("a frame on the wire").1[FrameLength::WIDTH..].to_vec();
    let (header, payload) = EnvelopeHeader::decode(&envelope).expect("a header");
    assert_eq!((header.serializer, header.manifest), (17, HeaderRef::Literal(manifest.into())));
    let payload = ControlPayload::Message(&envelope[payload..]);
    if message == Kind::SystemEnvelope {
      assert_eq!((payload.bytes(1), payload.varint(2)), (Ok(Some(b"text".as_slice())), Ok(Some(99))));
      assert_eq!((payload.bytes(3), payload.varint(4)), (Ok(Some(b"s".as_slice())), Ok(Some(3))));
    } else {
      assert_eq!(payload.varint(1), Ok(Some(4)));
    }
    assert_eq!(systems.receive(), (Outcome::Handled, Some(system(message, "text"))));
  }
}

// `Codecs.scala:175-184, 693-710`: what the serializer throws does not leave the connection.
#[test]
fn a_panic_of_the_serializer_costs_a_system_message_what_an_error_costs() {
  let mut systems = Systems::new();
  systems.handshake();
  for (text, is_sent) in
    [(UNSERIALIZABLE, false), (PANICS_WHEN_WRITTEN, false), (UNREADABLE, true), (PANICS_WHEN_READ, true)]
  {
    let envelope = OutboundEnvelope::new(system(Kind::SystemEnvelope, text));
    assert_eq!(systems.control.send_system(&envelope), is_sent, "{text}");
    systems.wire = systems.socket.frame(StreamId::Control).map(|frame| (StreamId::Control, frame));
    assert_eq!(systems.wire.is_some(), is_sent, "{text}");
    if is_sent {
      assert_eq!(systems.receive(), (Outcome::Rejected, None), "{text}");
    }
    systems.send(Kind::SystemEnvelope, StreamId::Control, Fault::Nothing, false);
    assert_eq!(systems.receive(), (Outcome::Handled, Some(system(Kind::SystemEnvelope, "text"))), "after {text}");
  }
}

#[test]
fn a_system_message_without_a_required_field_is_malformed() {
  let from = address(SENDER).encode().expect("an address");
  let nested = |field: u8| [&[field << 3 | 2, from.len() as u8], from.as_slice()].concat();
  let message: &[u8] = &[0x0A, 1, b'x'];
  let whole = [message, &[0x10, 99, 0x20, 1], &nested(5)].concat();
  for (manifest, payload, valid) in [
    (ControlManifest::SystemMessageEnvelope, whole, true),
    (ControlManifest::SystemMessageEnvelope, [message, &[0x20, 1], &nested(5)].concat(), false),
    (ControlManifest::SystemMessageEnvelope, [message, &[0x10, 99], &nested(5)].concat(), false),
    (ControlManifest::SystemMessageEnvelope, [message, &[0x10, 99, 0x20, 1]].concat(), false),
    (ControlManifest::SystemMessageDeliveryAck, [&[0x08, 1], nested(2).as_slice()].concat(), true),
    (ControlManifest::SystemMessageDeliveryAck, nested(2), false),
    (ControlManifest::SystemMessageDeliveryNack, vec![0x08, 1], false),
  ] {
    let expected = if valid { Ok(()) } else { Err(EnvelopeError::InvalidControlPayload) };
    assert_eq!(ControlPayload::check(manifest, &payload), expected, "{manifest:?} {payload:?}");
  }
}

/// The part of the spec's state that the connections show.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Observed {
  origin: Origin,
  calls: Vec<Call>,
  outcome: Outcome,
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<&'static str>>>,
}

#[derive(Debug, Deserialize)]
struct ComparedState {
  state: Observed,
  #[serde(skip)]
  log: Option<Log>,
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let (left, right) = (&self.state, &other.state);
    let differing: BTreeSet<_> = [
      ("origin", left.origin != right.origin),
      ("calls", left.calls != right.calls),
      ("outcome", left.outcome != right.outcome),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect();
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

struct CallsDriver {
  systems: Systems,
  observed: Observed,
  log: Log,
}

impl CallsDriver {
  fn new(log: Log) -> Self {
    Self { systems: Systems::new(), observed: Observed::default(), log }
  }

  fn origin(&self) -> Origin {
    let state = self.systems.receiver.association.state();
    if state.is_known_origin(SENDER) {
      Origin::Known
    } else if state.retired().contains(&SENDER) {
      Origin::Quarantined
    } else {
      Origin::Unknown
    }
  }
}

impl ReplayDriver for CallsDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    let pick = |name: &str| step.nondet_pick(name).expect("the step picks a value").clone();
    let outcome = match action {
      | "init" => {
        *self = Self::new(self.log.clone());
        Outcome::NothingYet
      },
      | "send" => {
        let stream = match Stream::deserialize(pick("stream"))? {
          | Stream::Control => StreamId::Control,
          | Stream::Ordinary => StreamId::Ordinary,
          | Stream::Large => StreamId::Large,
        };
        let (message, fault) = (Kind::deserialize(pick("message"))?, Fault::deserialize(pick("fault"))?);
        self.systems.send(message, stream, fault, bool::deserialize(pick("writes"))?)
      },
      // The broken versions of `receive` and `send` meet the production code of the same step.
      | "receive" | "mutantSkipsArteryMessages" | "mutantChecksOriginFirst" | "mutantReportsRejected" => {
        self.systems.receive().0
      },
      | "mutantSendsWithoutMetadata" => self.systems.send(Kind::UserMessage, StreamId::Ordinary, Fault::NoRoom, true),
      | "quarantine" => {
        self.systems.receiver.association.quarantine_peer();
        Outcome::NothingYet
      },
      | other => panic!("the driver does not know the action `{other}`"),
    };
    let calls = self.systems.probe.take().into_iter().map(|told| told.call).collect();
    self.observed = Observed { origin: self.origin(), calls, outcome };
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(ComparedState { state: self.observed.clone(), log: Some(self.log.clone()) })
  }
}

impl State<CallsDriver> for ComparedState {
  fn from_driver(driver: &CallsDriver) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for CallsDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the action `step` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(step: &str) -> (ReplayResult<()>, Log) {
  let log = Log::default();
  let driver = CallsDriver::new(log.clone());
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_instrument_calls_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_instrument_calls {step}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_instrument_calls_contract.qnt".into(),
          main: None,
          init: Some("init".to_owned()),
          step: Some(step.to_owned()),
          max_samples: Some(100),
          max_steps: Some(25),
          seed: "0x2590".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_instrument_calls_match_quint_spec() {
  let (outcome, log) = replay("step");
  if let Err(error) = outcome {
    panic!("`{}` diverges on {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
  }
  assert_eq!(*log.actions.borrow(), ["init", "quarantine", "receive", "send"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the broken action, and only on the fields
/// that the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_instrument_calls_reject_each_mutant() {
  for (mutant, differing) in [
    ("mutantSkipsArteryMessages", ["calls"].as_slice()),
    ("mutantChecksOriginFirst", &["calls"]),
    ("mutantReportsRejected", &["calls"]),
    ("mutantSendsWithoutMetadata", &["calls", "outcome"]),
  ] {
    let (outcome, log) = replay(&format!("{mutant}Step"));
    assert!(outcome.is_err(), "`{mutant}` agrees with the implementation");
    assert_eq!(*log.action.borrow(), mutant, "the replay stops at the broken action");
    assert_eq!(*log.differing.borrow(), differing.iter().copied().collect(), "`{mutant}`");
  }
}
