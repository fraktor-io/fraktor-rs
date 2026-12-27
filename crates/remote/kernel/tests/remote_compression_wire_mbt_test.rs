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

//! A class-manifest table is advertised, acknowledged, and used between two systems over bytes:
//! tests and the replay of `specs/interface/remote_compression_wire_contract.qnt` (#451).

use std::{
  borrow::Cow,
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  mem::take,
  path::Path,
  rc::Rc,
  result,
  result::Result as PortResult,
  sync::Arc,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, CompressionTable, InboundSampling, PeerCompression, TableKind},
  connection::{ControlConnection, InboundConnection, InboundEvent, OutboundConnection},
  control::{ControlCodec, UniqueAddress},
  envelope::{EnvelopeDecoder, EnvelopeError, EnvelopeHeader, HeaderRef, OutboundEnvelope},
  handshake::{ArteryAssociation, AssociationState, ControlSender, HandshakeTransportSettings},
  serialization::CompressionLimits,
};
use fraktor_remote_kernel_domain::{
  compression_table::TableVersion,
  framing::{FrameLength, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

const RECEIVER: u64 = 1;
const SENDER: u64 = 10;
const RESTARTED_SENDER: u64 = 20;

#[derive(Clone, Default)]
struct Socket(Rc<RefCell<Vec<u8>>>);

impl Socket {
  fn drain(&self) -> Vec<u8> {
    take(&mut *self.0.borrow_mut())
  }
}

impl RemoteTransportPort for Socket {
  fn write(&mut self, bytes: &[u8]) {
    self.0.borrow_mut().extend_from_slice(bytes);
  }

  fn close(&mut self) {}
}

/// Messages that are their own manifest, with an empty payload.
struct ManifestEcho;

impl RemoteSerializerPort<String> for ManifestEcho {
  type Error = ();

  fn identifier(&self, _: &String) -> PortResult<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, message: &'a String) -> PortResult<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(message))
  }

  fn serialize(&self, _: &String, _: &mut dyn FnMut(&[u8])) -> result::Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, _: u32, manifest: &str, _: &[u8]) -> Option<String> {
    Some(manifest.to_owned())
  }
}

type Lane = OutboundConnection<String, Socket, ManifestEcho>;
type Control = ControlConnection<String, Socket, ManifestEcho>;

/// One system: a lane to the peer, a control stream to it, and the two streams from it.
struct System {
  association: ArteryAssociation<OutboundEnvelope<String>, Lane, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  lane: Socket,
  control: Control,
  control_socket: Socket,
  from_lane: InboundConnection<String, ManifestEcho>,
  from_control: InboundConnection<String, ManifestEcho>,
}

#[derive(Debug, PartialEq, Eq)]
enum Received {
  Delivered { manifest: String, sender: Option<String>, recipient: Option<String> },
  Dropped(EnvelopeError),
  Refused,
  Nothing,
}

fn receiver_address() -> Address {
  Address::with_host_port("pekko", "receiver", "localhost", 2551)
}

fn sender_address() -> Address {
  Address::with_host_port("pekko", "sender", "localhost", 2552)
}

impl System {
  fn new(local: UniqueAddress, remote: Address, lane_stream: StreamId) -> Self {
    let (lane, control_socket) = (Socket::default(), Socket::default());
    let clock = FakeClock::default();
    let uid = local.uid();
    let sampling = InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeTransportSettings::DEFAULT.lane(lane_stream),
      AssociationState::new(),
      Lane::new(lane.clone(), ManifestEcho, TcpMagic::DEFAULT, lane_stream, uid),
      FakeTimer::new(clock.clone()),
      clock,
    );
    let inbound = || InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], ManifestEcho);
    let mut system = Self {
      association,
      sampling,
      lane,
      control: Control::new(control_socket.clone(), ManifestEcho, TcpMagic::DEFAULT, uid),
      control_socket,
      from_lane: inbound(),
      from_control: inbound(),
    };
    // The peer's connections are open; the streams of the tests hold whole frames only.
    assert_eq!(
      system.receive(StreamId::Control, &TcpMagic::DEFAULT.connection_header(StreamId::Control)),
      Received::Nothing
    );
    assert_eq!(system.receive(lane_stream, &TcpMagic::DEFAULT.connection_header(lane_stream)), Received::Nothing);
    system
  }

  fn receiver() -> Self {
    Self::new(UniqueAddress::new(receiver_address(), RECEIVER), sender_address(), StreamId::Ordinary)
  }

  fn sender(uid: u64) -> Self {
    Self::new(UniqueAddress::new(sender_address(), uid), receiver_address(), StreamId::Ordinary)
  }

  fn receive(&mut self, stream: StreamId, bytes: &[u8]) -> Received {
    let received = RefCell::new(Received::Nothing);
    let connection = if stream == StreamId::Control { &mut self.from_control } else { &mut self.from_lane };
    connection
      .receive(bytes, &mut self.association, &mut self.sampling, &mut self.control, |event| match event {
        | InboundEvent::Delivered { envelope, message: manifest } => {
          *received.borrow_mut() = Received::Delivered {
            manifest,
            sender: envelope.sender().map(str::to_owned),
            recipient: envelope.recipient().map(str::to_owned),
          }
        },
        | InboundEvent::Refused { .. } => *received.borrow_mut() = Received::Refused,
        | InboundEvent::Dropped(error) => *received.borrow_mut() = Received::Dropped(error),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("well-formed framing");
    received.into_inner()
  }

  /// The frames this system wrote to its control stream.
  fn control_frames(&self) -> Vec<u8> {
    frames(&self.control_socket)
  }

  fn send(&mut self, envelope: OutboundEnvelope<String>) -> Vec<u8> {
    self.association.pull();
    self.association.offer(envelope).expect("the lane takes the message");
    self.association.push_next();
    frames(&self.lane)
  }

  /// Offers a table with `entries` in this order, whatever the counts are.
  fn advertise(&mut self, kind: TableKind, entries: &[&str]) -> Vec<u8> {
    let compression = self.association.compression_mut().expect("a peer");
    let tables = match kind {
      | TableKind::ActorRef => compression.actor_refs_mut(),
      | TableKind::Manifest => compression.manifests_mut(),
    };
    let entries: Vec<Arc<str>> = entries.iter().map(|&entry| Arc::from(entry)).collect();
    let version = tables.inbound_mut().advertise(entries.clone()).expect("no table on offer");
    let table = CompressionTable::new(tables.peer_uid(), version, entries.into_iter().zip(0..).collect());
    let from = self.association.local().clone();
    self.control.send_compression(&CompressionMessage::Advertisement { kind, from, table });
    self.control_frames()
  }

  fn tables(&self, kind: TableKind) -> Option<&PeerCompression<Arc<str>>> {
    self.association.compression().map(|compression| match kind {
      | TableKind::ActorRef => compression.actor_refs(),
      | TableKind::Manifest => compression.manifests(),
    })
  }
}

fn message(manifest: &str) -> OutboundEnvelope<String> {
  OutboundEnvelope::new(manifest.to_owned())
}

fn delivered(manifest: &str) -> Received {
  Received::Delivered { manifest: manifest.to_owned(), sender: None, recipient: None }
}

/// What was written since the last call, without the header that opens the connection.
fn frames(socket: &Socket) -> Vec<u8> {
  let bytes = socket.drain();
  let opened = [StreamId::Control, StreamId::Ordinary, StreamId::Large]
    .into_iter()
    .find_map(|stream| bytes.strip_prefix(TcpMagic::DEFAULT.connection_header(stream).as_slice()));
  opened.map_or_else(|| bytes.clone(), <[u8]>::to_vec)
}

fn header_of(frame: &[u8]) -> EnvelopeHeader {
  EnvelopeHeader::decode(&frame[FrameLength::WIDTH..]).expect("a complete header").0
}

/// The frame of an empty message under `header`.
fn frame_of(header: &EnvelopeHeader) -> Vec<u8> {
  let mut body = Vec::new();
  header.encode(&mut body).expect("an encodable header");
  let size = u32::try_from(body.len()).expect("a frame size");
  [FrameLength::encode_header(size).as_slice(), &body].concat()
}

/// `sender` handshakes on its lane; `receiver` answers on its control stream.
fn handshake(sender: &mut System, receiver: &mut System) {
  sender.association.pull();
  let request = frames(&sender.lane);
  assert_eq!(receiver.receive(StreamId::Ordinary, &request), Received::Nothing);
  let response = receiver.control_frames();
  assert_eq!(sender.receive(StreamId::Control, &response), Received::Nothing);
  assert_eq!(sender.association.state().peer_uid(), Some(RECEIVER));
}

fn connected() -> (System, System) {
  let (mut sender, mut receiver) = (System::sender(SENDER), System::receiver());
  handshake(&mut sender, &mut receiver);
  (sender, receiver)
}

fn version(value: u8) -> TableVersion {
  TableVersion::new(value).expect("a table version")
}

#[test]
fn an_advertised_table_shortens_the_frames_after_it() {
  let (mut sender, mut receiver) = connected();
  let literal = sender.send(message("a-long-class-manifest"));
  assert_eq!(header_of(&literal).manifest, HeaderRef::Literal("a-long-class-manifest".into()));

  let ad = receiver.advertise(TableKind::Manifest, &["other", "a-long-class-manifest"]);
  assert_eq!(sender.receive(StreamId::Control, &ad), Received::Nothing);
  let ack = sender.control_frames();
  assert_eq!(receiver.receive(StreamId::Control, &ack), Received::Nothing);
  assert_eq!(receiver.tables(TableKind::Manifest).expect("a peer").inbound().versions().active(), version(1));

  let compressed = sender.send(message("a-long-class-manifest"));
  let header = header_of(&compressed);
  assert_eq!((header.manifest_table_version, header.manifest), (1, HeaderRef::Compressed(1)));
  assert!(compressed.len() < literal.len());
  assert_eq!(receiver.receive(StreamId::Ordinary, &compressed), delivered("a-long-class-manifest"));

  let unknown = sender.send(message("not-in-the-table"));
  assert_eq!(header_of(&unknown).manifest, HeaderRef::Literal("not-in-the-table".into()));
  assert_eq!(receiver.receive(StreamId::Ordinary, &unknown), delivered("not-in-the-table"));
}

#[test]
fn an_actor_ref_table_replaces_the_paths_it_holds() {
  let (mut sender, mut receiver) = connected();
  let (known, unknown) = ("pekko://receiver@localhost:2551/user/a#1", "pekko://receiver@localhost:2551/user/b#2");
  let ad = receiver.advertise(TableKind::ActorRef, &[known]);
  assert_eq!(sender.receive(StreamId::Control, &ad), Received::Nothing);
  let ack = sender.control_frames();
  assert_eq!(header_of(&ack).manifest, HeaderRef::Literal("g".into()));
  assert_eq!(receiver.receive(StreamId::Control, &ack), Received::Nothing);

  let literal = |path: &str| HeaderRef::Literal(path.into());
  for (from, to, sent) in [
    (Some(known), Some(unknown), (Some(HeaderRef::Compressed(0)), Some(literal(unknown)))),
    (Some(unknown), Some(known), (Some(literal(unknown)), Some(HeaderRef::Compressed(0)))),
    (None, Some(known), (None, Some(HeaderRef::Compressed(0)))),
    (None, None, (None, None)),
  ] {
    let mut envelope = OutboundEnvelope::new("m".to_owned());
    if let Some(path) = from {
      envelope = envelope.with_sender(path.into());
    }
    if let Some(path) = to {
      envelope = envelope.with_recipient(path.into());
    }
    let frame = sender.send(envelope);
    let header = header_of(&frame);
    assert_eq!((header.actor_ref_table_version, header.manifest_table_version), (1, 0));
    assert_eq!((header.sender, header.recipient), sent);
    let expected = Received::Delivered {
      manifest: "m".to_owned(),
      sender: from.map(str::to_owned),
      recipient: to.map(str::to_owned),
    };
    assert_eq!(receiver.receive(StreamId::Ordinary, &frame), expected);
  }
}

#[test]
fn a_message_with_an_unknown_actor_ref_is_dropped_alone() {
  let (mut sender, mut receiver) = connected();
  let mut header = header_of(&sender.send(message("m")));
  for (from, to) in [(Some(HeaderRef::Compressed(0)), None), (None, Some(HeaderRef::Compressed(0)))] {
    (header.sender, header.recipient) = (from, to);
    assert_eq!(
      receiver.receive(StreamId::Ordinary, &frame_of(&header)),
      Received::Dropped(EnvelopeError::UnknownActorRef)
    );
  }
  let next = sender.send(message("next"));
  assert_eq!(receiver.receive(StreamId::Ordinary, &next), delivered("next"));
}

/// The version in use and whether a table is on offer.
fn inbound_state(receiver: &System, kind: TableKind) -> (TableVersion, bool) {
  let versions = receiver.tables(kind).expect("a peer").inbound().versions();
  (versions.active(), versions.is_advertising())
}

// The decoders of the two streams have no tables (`NoInboundCompressions`,
// `ArteryTcpTransport.scala:398`, `ArteryTransport.scala:977-979`).
#[test]
fn an_id_is_resolved_on_the_ordinary_stream_only() {
  for (kind, unknown) in
    [(TableKind::ActorRef, EnvelopeError::UnknownActorRef), (TableKind::Manifest, EnvelopeError::UnknownManifest)]
  {
    for stream in [StreamId::Control, StreamId::Large, StreamId::Ordinary] {
      let (mut sender, mut receiver) = connected();
      let mut header = header_of(&sender.send(message("m")));
      receiver.advertise(kind, &["m"]);
      match kind {
        | TableKind::ActorRef => {
          (header.actor_ref_table_version, header.recipient) = (1, Some(HeaderRef::Compressed(0)))
        },
        | TableKind::Manifest => (header.manifest_table_version, header.manifest) = (1, HeaderRef::Compressed(0)),
      }
      if stream == StreamId::Large {
        receiver.from_lane = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], ManifestEcho);
        assert_eq!(receiver.receive(stream, &TcpMagic::DEFAULT.connection_header(stream)), Received::Nothing);
      }
      let received = receiver.receive(stream, &frame_of(&header));
      if stream == StreamId::Ordinary {
        assert!(matches!(received, Received::Delivered { .. }), "{kind:?}: {received:?}");
        assert_eq!(inbound_state(&receiver, kind), (version(1), false), "the first use confirms the {kind:?} table");
      } else {
        assert_eq!(received, Received::Dropped(unknown), "{kind:?} on {stream:?}");
        assert_eq!(inbound_state(&receiver, kind), (version(0), true), "{kind:?} on {stream:?} confirms no table");
      }
    }
  }
}

// `Codecs.scala:430-487` reads the recipient, the sender, and the manifest before it drops a message.
#[test]
fn a_message_with_an_unknown_actor_ref_still_confirms_its_manifest_table() {
  let (mut sender, mut receiver) = connected();
  let mut header = header_of(&sender.send(message("m")));
  receiver.advertise(TableKind::Manifest, &["m"]);
  header.sender = Some(HeaderRef::Compressed(0));
  (header.manifest_table_version, header.manifest) = (1, HeaderRef::Compressed(0));
  let received = receiver.receive(StreamId::Ordinary, &frame_of(&header));
  assert_eq!(received, Received::Dropped(EnvelopeError::UnknownActorRef));
  assert_eq!(inbound_state(&receiver, TableKind::Manifest), (version(1), false));
}

/// A UID that the peer had before is still admitted, but the handshake of the next one closed its tables
/// (`Association.scala:313-322`, `InboundCompressions.scala:217-220`).
#[test]
fn an_earlier_uid_is_delivered_but_its_ids_resolve_only_while_its_tables_are_open() {
  for (kind, unknown) in
    [(TableKind::ActorRef, EnvelopeError::UnknownActorRef), (TableKind::Manifest, EnvelopeError::UnknownManifest)]
  {
    let (mut sender, mut receiver) = connected();
    let literal = sender.send(message("m"));
    receiver.advertise(kind, &["m"]);
    let mut header = header_of(&literal);
    match kind {
      | TableKind::ActorRef => (header.actor_ref_table_version, header.recipient) = (1, Some(HeaderRef::Compressed(0))),
      | TableKind::Manifest => (header.manifest_table_version, header.manifest) = (1, HeaderRef::Compressed(0)),
    }
    let compressed = frame_of(&header);
    let resolved = receiver.receive(StreamId::Ordinary, &compressed);
    assert!(matches!(resolved, Received::Delivered { .. }), "{kind:?} is open: {resolved:?}");

    let mut restarted = System::sender(RESTARTED_SENDER);
    handshake(&mut restarted, &mut receiver);
    // The new incarnation shares a table under the same version, which holds something else.
    receiver.advertise(kind, &["other"]);
    assert_eq!(receiver.receive(StreamId::Ordinary, &compressed), Received::Dropped(unknown), "{kind:?} is closed");
    assert_eq!(receiver.receive(StreamId::Ordinary, &literal), delivered("m"), "{kind:?}: a literal needs no table");
    assert_eq!(inbound_state(&receiver, kind), (version(0), true), "{kind:?}: the current table is not confirmed");
  }
}

/// Advertises version 1 to a connected sender and returns the outcome; nothing may be acknowledged.
fn refused_advertisement(from: UniqueAddress, origin_uid: u64, entries: usize, stream: StreamId) -> Received {
  let (mut sender, _receiver) = connected();
  let dictionary = (0..).take(entries).map(|id| (format!("m{id}").into(), id)).collect();
  let table = CompressionTable::new(SENDER, version(1), dictionary);
  let ad = CompressionMessage::Advertisement { kind: TableKind::Manifest, from, table };
  let frame = ControlCodec::encode_compression(&ad, origin_uid).expect("an encodable table");
  let received = sender.receive(stream, &frame);
  assert_eq!(sender.control_frames(), Vec::<u8>::new());
  assert_eq!(sender.tables(TableKind::Manifest).expect("a peer").outbound(), PeerCompression::new(RECEIVER).outbound());
  received
}

#[test]
fn a_table_from_elsewhere_is_ignored() {
  let peer = UniqueAddress::new(receiver_address(), RECEIVER);
  let elsewhere = UniqueAddress::new(sender_address(), RECEIVER);
  let earlier = UniqueAddress::new(receiver_address(), RECEIVER + 1);
  assert_eq!(refused_advertisement(elsewhere, RECEIVER, 1, StreamId::Control), Received::Nothing);
  assert_eq!(refused_advertisement(earlier, RECEIVER, 1, StreamId::Control), Received::Nothing);
  assert_eq!(refused_advertisement(peer.clone(), RECEIVER + 1, 1, StreamId::Control), Received::Refused);
  assert_eq!(refused_advertisement(peer, RECEIVER, 1, StreamId::Ordinary), Received::Nothing);
}

#[test]
fn a_table_above_the_entry_limit_is_dropped() {
  let peer = UniqueAddress::new(receiver_address(), RECEIVER);
  assert_eq!(
    refused_advertisement(peer, RECEIVER, 257, StreamId::Control),
    Received::Dropped(EnvelopeError::InvalidControlPayload)
  );
}

#[test]
fn the_large_stream_does_not_compress() {
  let mut sender = System::new(UniqueAddress::new(sender_address(), SENDER), receiver_address(), StreamId::Large);
  let mut receiver = System::receiver();
  handshake(&mut sender, &mut receiver);
  let ad = receiver.advertise(TableKind::Manifest, &["m"]);
  assert_eq!(sender.receive(StreamId::Control, &ad), Received::Nothing);
  assert_eq!(sender.tables(TableKind::Manifest).expect("a peer").outbound().table().version(), version(1));
  let header = header_of(&sender.send(message("m")));
  assert_eq!((header.manifest_table_version, header.manifest), (0, HeaderRef::Literal("m".into())));
}

/// The spec's state as the public API and the frames in flight show it.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  sender: u64,
  peer: u64,
  send_version: u8,
  active_version: u8,
  advertising: bool,
  ads: Vec<Named>,
  acks: Vec<Named>,
  messages: Vec<Message>,
  outcome: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Named {
  uid: u64,
  version: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Message {
  uid: u64,
  version: u8,
  index: i64,
  manifest: String,
}

/// The names of the fields that differ.
fn differing_fields(left: &Observed, right: &Observed) -> BTreeSet<String> {
  let fields = |state: &Observed| match to_value(state).expect("plain data") {
    | Value::Object(fields) => fields,
    | other => panic!("a state is a record, got {other}"),
  };
  let right = fields(right);
  fields(left).into_iter().filter(|(name, value)| right.get(name) != Some(value)).map(|(name, _)| name).collect()
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<String>>>,
}

struct WireDriver {
  /// Which tables the walk is about. The entry travels as the manifest or as both actor refs.
  kind: TableKind,
  sender_uid: u64,
  sender: System,
  receiver: System,
  /// Frames in flight, each with what its bytes say.
  ads: VecDeque<(Vec<u8>, Named)>,
  acks: VecDeque<(Vec<u8>, Named)>,
  messages: VecDeque<(Vec<u8>, Message)>,
  outcome: String,
  log: Log,
}

/// The compression message of a control frame.
fn compression_message(frame: &[u8]) -> CompressionMessage {
  let mut decoder = EnvelopeDecoder::new();
  decoder.acquire(frame[FrameLength::WIDTH..].to_vec()).expect("an idle decoder");
  let envelope = decoder.decode().expect("a control envelope");
  ControlCodec::decode_compression(envelope, CompressionLimits::default())
    .expect("a complete message")
    .expect("a compression message")
}

/// What a control message of `origin` leads to at `system`.
fn control_outcome(system: &System, origin: u64) -> Received {
  if system.association.state().is_known_origin(origin) {
    Received::Nothing
  } else {
    Received::Refused
  }
}

impl WireDriver {
  fn new(kind: TableKind, log: Log) -> Self {
    Self {
      kind,
      sender_uid: SENDER,
      sender: System::sender(SENDER),
      receiver: System::receiver(),
      ads: VecDeque::new(),
      acks: VecDeque::new(),
      messages: VecDeque::new(),
      outcome: "none".to_owned(),
      log,
    }
  }

  fn advertise(&mut self) {
    let active = self.receiver.tables(self.kind).expect("a peer").inbound().versions().active();
    let manifests = if active.next().value() % 2 == 1 { ["a", "b"] } else { ["b", "a"] };
    let frame = self.receiver.advertise(self.kind, &manifests);
    let CompressionMessage::Advertisement { table, .. } = compression_message(&frame) else {
      panic!("the receiver advertises a table");
    };
    self.ads.push_back((frame, Named { uid: table.origin_uid(), version: table.version().value() }));
  }

  fn receive_ad(&mut self) {
    let (frame, _) = self.ads.pop_front().expect("an advertisement in flight");
    let expected = control_outcome(&self.sender, RECEIVER);
    assert_eq!(self.sender.receive(StreamId::Control, &frame), expected);
    let answer = self.sender.control_frames();
    if !answer.is_empty() {
      let CompressionMessage::Ack { from, version, .. } = compression_message(&answer) else {
        panic!("the sender acknowledges a table");
      };
      self.acks.push_back((answer, Named { uid: from.uid(), version: version.value() }));
    }
  }

  fn send(&mut self, entry: String) {
    let frame = self.sender.send(match self.kind {
      | TableKind::ActorRef => message("m").with_sender(entry.as_str().into()).with_recipient(entry.as_str().into()),
      | TableKind::Manifest => message(&entry),
    });
    let header = header_of(&frame);
    let (version, reference) = match self.kind {
      | TableKind::ActorRef => {
        assert_eq!(header.sender, header.recipient);
        (header.actor_ref_table_version, header.recipient.expect("a recipient"))
      },
      | TableKind::Manifest => (header.manifest_table_version, header.manifest),
    };
    let index = match reference {
      | HeaderRef::Compressed(id) => i64::from(id),
      | HeaderRef::Literal(text) => {
        assert_eq!(text.as_ref(), entry);
        -1
      },
    };
    self.messages.push_back((frame, Message { uid: header.origin_uid, version, index, manifest: entry }));
  }

  fn receive_message(&mut self) {
    let (frame, message) = self.messages.pop_front().expect("a message in flight");
    let current = self.receiver.association.state().peer_uid() == Some(message.uid);
    let received = match (self.kind, self.receiver.receive(StreamId::Ordinary, &frame)) {
      | (TableKind::Manifest, Received::Delivered { manifest, .. }) => manifest,
      | (TableKind::ActorRef, Received::Delivered { sender, recipient, .. }) => {
        assert_eq!(sender, recipient);
        recipient.expect("a recipient")
      },
      | (TableKind::Manifest, Received::Dropped(EnvelopeError::UnknownManifest))
      | (TableKind::ActorRef, Received::Dropped(EnvelopeError::UnknownActorRef)) => {
        if current { "unknownManifest" } else { "closedTable" }.to_owned()
      },
      | (_, Received::Dropped(error)) => panic!("the frame decodes: {error:?}"),
      | (_, Received::Refused) => "refused".to_owned(),
      | (_, Received::Nothing) => panic!("a user message has an outcome"),
    };
    let known = ["refused", "closedTable", "unknownManifest", &message.manifest].contains(&received.as_str());
    self.outcome = if known { received } else { "wrongManifest".to_owned() };
  }

  fn observed(&self) -> Observed {
    let inbound = self.receiver.tables(self.kind).map(|tables| *tables.inbound().versions());
    let outbound = self.sender.tables(self.kind).map(|tables| tables.outbound().table().version());
    Observed {
      sender: self.sender_uid,
      peer: self.receiver.association.state().peer_uid().unwrap_or(0),
      send_version: outbound.map_or(0, TableVersion::value),
      active_version: inbound.map_or(0, |versions| versions.active().value()),
      advertising: inbound.is_some_and(|versions| versions.is_advertising()),
      ads: self.ads.iter().map(|(_, ad)| ad.clone()).collect(),
      acks: self.acks.iter().map(|(_, ack)| ack.clone()).collect(),
      messages: self.messages.iter().map(|(_, message)| message.clone()).collect(),
      outcome: self.outcome.clone(),
    }
  }
}

#[derive(Debug, Deserialize)]
#[serde(from = "Observed")]
struct ComparedState {
  observed: Observed,
  log: Option<Log>,
}

impl From<Observed> for ComparedState {
  fn from(observed: Observed) -> Self {
    Self { observed, log: None }
  }
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let differing = differing_fields(&self.observed, &other.observed);
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

impl ReplayDriver for WireDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    "none".clone_into(&mut self.outcome);
    match action {
      | init if init.starts_with("init") => *self = Self::new(self.kind, self.log.clone()),
      | "handshake" => handshake(&mut self.sender, &mut self.receiver),
      | "restartSender" => {
        self.sender_uid = RESTARTED_SENDER;
        self.sender = System::sender(RESTARTED_SENDER);
      },
      | "advertise" => self.advertise(),
      | "receiveAd" => self.receive_ad(),
      | "receiveAck" => {
        let (frame, _) = self.acks.pop_front().expect("an acknowledgement in flight");
        let expected = control_outcome(&self.receiver, header_of(&frame).origin_uid);
        assert_eq!(self.receiver.receive(StreamId::Control, &frame), expected);
      },
      | "sendMessage" => {
        let manifest = step.nondet_pick("manifest").expect("the step picks a manifest");
        self.send(String::deserialize(manifest.clone())?);
      },
      | "receiveMessage" => self.receive_message(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(ComparedState { observed: self.observed(), log: Some(self.log.clone()) })
  }
}

impl State<WireDriver> for ComparedState {
  fn from_driver(driver: &WireDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for WireDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(kind: TableKind, init: &str) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = WireDriver::new(kind, log.clone());
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_compression_wire_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_compression_wire {kind:?} {init}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_compression_wire_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(200),
          max_steps: Some(25),
          seed: "0x451".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_compression_wire_matches_quint_spec() {
  for kind in [TableKind::ActorRef, TableKind::Manifest] {
    let (outcome, log) = replay(kind, "init");
    if let Err(error) = outcome {
      panic!("{kind:?}: `{}` diverges on {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
    }
    let expected =
      ["advertise", "handshake", "init", "receiveAck", "receiveAd", "receiveMessage", "restartSender", "sendMessage"];
    assert_eq!(*log.actions.borrow(), expected.map(str::to_owned).into());
  }
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and only
/// on the fields it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_compression_wire_rejects_each_mutant() {
  for (mutant, action, governed) in [
    ("initInstallsForeignTable", "receiveAd", ["acks", "sendVersion"].as_slice()),
    ("initWithholdsAck", "receiveAd", &["acks"]),
    ("initTakesAckOfEarlierSender", "receiveAck", &["activeVersion", "advertising"]),
    ("initRefusesTableBeforeAck", "receiveMessage", &["activeVersion", "advertising", "outcome"]),
    ("initSendsLiteralWithTable", "sendMessage", &["messages"]),
    ("initRefusesEarlierSender", "receiveMessage", &["outcome"]),
    ("initResolvesClosedTable", "receiveMessage", &["outcome"]),
  ] {
    for kind in [TableKind::ActorRef, TableKind::Manifest] {
      let (outcome, log) = replay(kind, mutant);
      assert!(outcome.is_err(), "{kind:?}: `{mutant}` agrees with the implementation");
      let differing = log.differing.borrow();
      assert_eq!(*log.action.borrow(), action, "{kind:?}: `{mutant}` diverges on {differing:?}");
      let governed: BTreeSet<String> = governed.iter().map(|&field| field.to_owned()).collect();
      assert_eq!(*differing, governed, "{kind:?}: `{mutant}` diverges on other fields");
    }
  }
}
