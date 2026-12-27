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

//! When a receiver offers its peer a table of the manifests it used: tests over bytes and the
//! replay of `specs/interface/remote_compression_advertise_contract.qnt` (#451).

use std::borrow::Cow;
use std::result::Result as PortResult;
use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc, result, sync::Arc};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, CompressionTable, InboundCompression, InboundSampling, TableKind},
  connection::{InboundConnection, InboundEvent, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem,
  },
};
use fraktor_remote_kernel_domain::{
  compression_table::TableVersion,
  envelope_header::FixedHeader,
  framing::{FrameLength, FrameLimits, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteSerializerPort, TimerKey};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

const LOCAL_UID: u64 = 1;
const PEER: u64 = 10;

/// Decodes a payload to the manifest it was resolved with.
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

struct Discard;

impl HandshakeOutlet<String> for Discard {
  fn push(&mut self, _: OutboundItem<String>) {}
}

impl ControlSender for Discard {
  fn send_control(&mut self, _: HandshakeReply) {}

  fn send_compression(&mut self, message: &CompressionMessage) {
    panic!("the peer offers no table: {message:?}");
  }
}

fn peer_address(uid: u64) -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "peer", "localhost", 2552), uid)
}

/// A system that receives from one peer.
struct Receiver {
  /// UID of the peer that sends.
  peer: u64,
  association: ArteryAssociation<String, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  control: InboundConnection<String, ManifestEcho>,
  ordinary: InboundConnection<String, ManifestEcho>,
  large: InboundConnection<String, ManifestEcho>,
}

impl Receiver {
  /// Connected on all three streams, before the handshake.
  fn unassociated() -> Self {
    let clock = FakeClock::default();
    let local = Address::with_host_port("pekko", "local", "localhost", 2551);
    let connection = || InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], ManifestEcho);
    let mut receiver = Self {
      peer: PEER,
      sampling: InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone()),
      association: ArteryAssociation::new(
        UniqueAddress::new(local, LOCAL_UID),
        peer_address(PEER).address().clone(),
        HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
        AssociationState::new(),
        Discard,
        FakeTimer::new(clock.clone()),
        clock,
      ),
      control: connection(),
      ordinary: connection(),
      large: connection(),
    };
    for stream in [StreamId::Control, StreamId::Ordinary, StreamId::Large] {
      receiver.receive(stream, &TcpMagic::DEFAULT.connection_header(stream));
    }
    receiver
  }

  fn new() -> Self {
    let mut receiver = Self::unassociated();
    receiver.handshake(StreamId::Control);
    receiver
  }

  fn receive(&mut self, stream: StreamId, bytes: &[u8]) {
    assert_eq!(self.dropped(stream, bytes), None);
  }

  /// Receives `bytes` and returns why a frame of them was dropped.
  fn dropped(&mut self, stream: StreamId, bytes: &[u8]) -> Option<EnvelopeError> {
    let mut dropped = None;
    let connection = match stream {
      | StreamId::Control => &mut self.control,
      | StreamId::Ordinary => &mut self.ordinary,
      | StreamId::Large => &mut self.large,
    };
    connection
      .receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => {},
        | InboundEvent::Refused { .. } => {},
        | InboundEvent::Dropped(error) => dropped = Some(error),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("well-formed framing");
    dropped
  }

  fn handshake(&mut self, stream: StreamId) {
    self.handshake_of(self.peer, stream);
  }

  fn handshake_of(&mut self, uid: u64, stream: StreamId) {
    let from = peer_address(uid);
    let request = HandshakeReq::new(from, self.association.local().address().clone());
    let frame = ControlCodec::encode(&HandshakeMessage::Request(request), uid).expect("an encodable request");
    self.receive(stream, &frame);
    assert_eq!(self.association.state().peer_uid(), Some(uid));
  }

  /// The peer restarts: another UID at the same address.
  fn replace_peer(&mut self) {
    self.peer += 1;
    self.handshake(StreamId::Control);
  }

  fn user(&mut self, stream: StreamId, manifest: &str) {
    let frame = ControlCodec::frame(99, manifest, self.peer, &[]).expect("an encodable frame");
    self.receive(stream, &frame);
  }

  /// The header of a message of `origin_uid` with manifest `m`, whose ids are of a table that was never
  /// offered.
  fn header(origin_uid: u64, sender: Option<HeaderRef>, recipient: Option<HeaderRef>) -> EnvelopeHeader {
    EnvelopeHeader {
      version: FixedHeader::HIGHEST_VERSION,
      actor_ref_table_version: 100,
      manifest_table_version: 100,
      origin_uid,
      serializer: 99,
      sender,
      recipient,
      manifest: HeaderRef::Literal("m".into()),
      metadata: None,
    }
  }

  fn frame(header: &EnvelopeHeader) -> Vec<u8> {
    let mut body = Vec::new();
    header.encode(&mut body).expect("an encodable header");
    let size = u32::try_from(body.len()).expect("a frame size");
    [FrameLength::encode_header(size).as_slice(), &body].concat()
  }

  /// A message from the actor at `sender` to the one at `recipient`.
  fn between(&mut self, stream: StreamId, sender: Option<&str>, recipient: Option<&str>) {
    self.between_from(self.peer, stream, sender, recipient);
  }

  /// The same from a system with the UID `origin_uid`.
  fn between_from(&mut self, origin_uid: u64, stream: StreamId, sender: Option<&str>, recipient: Option<&str>) {
    let reference = |path: &str| HeaderRef::Literal(path.into());
    let header = Self::header(origin_uid, sender.map(reference), recipient.map(reference));
    self.receive(stream, &Self::frame(&header));
  }

  /// A message with an unknown id of `kind`.
  fn unknown_id(&mut self, kind: TableKind) {
    self.unknown_id_from(self.peer, kind);
  }

  fn unknown_id_from(&mut self, uid: u64, kind: TableKind) {
    let mut header = Self::header(uid, None, None);
    let unknown = match kind {
      | TableKind::ActorRef => {
        header.sender = Some(HeaderRef::Compressed(0));
        EnvelopeError::UnknownActorRef
      },
      | TableKind::Manifest => {
        header.manifest = HeaderRef::Compressed(0);
        EnvelopeError::UnknownManifest
      },
    };
    assert_eq!(self.dropped(StreamId::Ordinary, &Self::frame(&header)), Some(unknown));
  }

  fn acknowledge(&mut self, kind: TableKind) {
    let ack = CompressionMessage::Ack { kind, from: peer_address(self.peer), version: self.next_version(kind) };
    let frame = ControlCodec::encode_compression(&ack, self.peer).expect("an encodable acknowledgement");
    self.receive(StreamId::Control, &frame);
  }

  fn inbound(&self, kind: TableKind) -> &InboundCompression<Arc<str>> {
    let compression = self.association.compression().expect("a peer");
    match kind {
      | TableKind::ActorRef => compression.actor_refs().inbound(),
      | TableKind::Manifest => compression.manifests().inbound(),
    }
  }

  fn next_version(&self, kind: TableKind) -> TableVersion {
    self.inbound(kind).versions().next_version()
  }

  /// The manifest table that the tick sends.
  fn tick(&mut self) -> Option<CompressionTable<Arc<str>>> {
    self.tick_of(TableKind::Manifest)
  }

  fn tick_of(&mut self, of: TableKind) -> Option<CompressionTable<Arc<str>>> {
    let timer = match of {
      | TableKind::ActorRef => TimerKey::AdvertiseActorRefs,
      | TableKind::Manifest => TimerKey::AdvertiseManifests,
    };
    self.association.on_timer(timer);
    match self.association.take_advertisement()? {
      | CompressionMessage::Advertisement { kind, from, table } => {
        assert_eq!((kind, from.uid(), table.origin_uid()), (of, LOCAL_UID, self.peer));
        Some(table)
      },
      | other => panic!("a tick offers a table, got {other:?}"),
    }
  }
}

fn entries(table: &CompressionTable<Arc<str>>) -> BTreeSet<String> {
  table.dictionary().iter().map(|(manifest, _)| manifest.to_string()).collect()
}

#[test]
fn a_full_table_holds_the_manifests_used_most() {
  let mut receiver = Receiver::new();
  for rare in 0..300 {
    receiver.user(StreamId::Ordinary, &format!("rare-{rare}"));
  }
  for _ in 0..10 {
    receiver.user(StreamId::Ordinary, "frequent");
  }
  let table = receiver.tick().expect("a used peer is offered a table");
  assert_eq!(table.dictionary().len(), 256);
  assert!(table.compress("frequent").is_some());
}

// Pekko does not bound the encoded size of a table either: its encoder discards a frame that is too
// large (`Codecs.scala:185-192`), and the table is given up after three resends
// (`InboundCompressions.scala:550-573`).
#[test]
fn a_table_too_large_for_a_frame_does_not_block_the_next_one() {
  let mut receiver = Receiver::new();
  for id in 0..256 {
    receiver.user(StreamId::Ordinary, &format!("{id:01024}"));
  }
  let table = receiver.tick().expect("a used peer is offered a table");
  let ad =
    CompressionMessage::Advertisement { kind: TableKind::Manifest, from: peer_address(PEER), table: table.clone() };
  let frame = ControlCodec::encode_compression(&ad, LOCAL_UID).expect("an encodable table");
  assert!(frame.len() > FrameLimits::DEFAULT.limit_for(StreamId::Control) as usize, "the connection drops it");

  for _ in 0..3 {
    assert_eq!(receiver.tick().as_ref(), Some(&table), "the table is resent");
  }
  assert_eq!(receiver.tick(), None, "the table is given up");
  receiver.user(StreamId::Ordinary, "next");
  let next = receiver.tick().expect("the next table is offered");
  assert_ne!(next.version(), table.version());
}

#[test]
fn only_the_ordinary_stream_is_counted() {
  let mut receiver = Receiver::new();
  receiver.user(StreamId::Large, "large");
  receiver.handshake(StreamId::Control);
  assert_eq!(receiver.tick(), None, "neither stream decodes with counted tables");
  receiver.user(StreamId::Ordinary, "ordinary");
  assert_eq!(entries(&receiver.tick().expect("a table")), BTreeSet::from(["ordinary".to_owned()]));
}

#[test]
fn a_handshake_request_on_the_ordinary_stream_is_counted_once_the_peer_is_known() {
  let mut receiver = Receiver::unassociated();
  assert_eq!(receiver.tick(), None, "no peer yet");
  receiver.handshake(StreamId::Ordinary);
  assert_eq!(receiver.tick(), None, "the peer was not known when the request arrived");
  receiver.handshake(StreamId::Ordinary);
  assert_eq!(entries(&receiver.tick().expect("a table")), BTreeSet::from(["d".to_owned()]));
}

#[test]
fn the_paths_of_lasting_actors_are_counted() {
  let mut receiver = Receiver::new();
  receiver.between(StreamId::Ordinary, None, None);
  assert_eq!(receiver.tick_of(TableKind::ActorRef), None, "the message names no actor");
  let (from, to) = ("pekko://peer@localhost:2552/user/temp#1", "pekko://local@localhost:2551/user/b#2");
  receiver.between(StreamId::Large, Some(from), Some(to));
  assert_eq!(receiver.tick_of(TableKind::ActorRef), None, "the large stream is not counted");
  receiver.between(StreamId::Ordinary, Some(from), Some(to));
  for temporary in ["pekko://peer@localhost:2552/temp/$a", "pekko://peer/temp/b"] {
    receiver.between(StreamId::Ordinary, Some(temporary), Some(to));
  }
  let table = receiver.tick_of(TableKind::ActorRef).expect("a table");
  assert_eq!(entries(&table), BTreeSet::from([from.to_owned(), to.to_owned()]));
}

// The lookup creates the counter (`InboundCompressions.scala:129-130,140-141,145-146,178-179`), which starts in use.
#[test]
fn a_frame_with_an_unknown_id_is_answered_with_one_empty_table() {
  for (kind, other) in [(TableKind::ActorRef, TableKind::Manifest), (TableKind::Manifest, TableKind::ActorRef)] {
    let mut receiver = Receiver::new();
    receiver.unknown_id(kind);
    assert_eq!(receiver.tick_of(other), None, "nothing of the other kind was looked up");
    assert_eq!(entries(&receiver.tick_of(kind).expect("a table")), BTreeSet::new());
    receiver.acknowledge(kind);
    receiver.unknown_id(kind);
    assert_eq!(receiver.tick_of(kind), None, "{kind:?}: the message was dropped and counts for nothing");
  }
}

// `Association.scala:296-298` does nothing when the UID is the one it knows.
#[test]
fn a_repeated_handshake_keeps_the_counts() {
  let mut receiver = Receiver::new();
  receiver.user(StreamId::Ordinary, "a");
  receiver.handshake(StreamId::Control);
  assert_eq!(entries(&receiver.tick().expect("a table")), BTreeSet::from(["a".to_owned()]));
}

/// A frame is decoded before its origin is checked, but only an admitted origin fills the tables that are
/// offered to it.
#[test]
fn only_the_frames_of_the_current_peer_are_counted() {
  let before_handshake = || {
    let mut receiver = Receiver::unassociated();
    receiver.between_from(PEER, StreamId::Ordinary, Some("pekko://x/user/a"), Some("pekko://x/user/b"));
    receiver.handshake(StreamId::Control);
    receiver
  };
  let other_uid = || {
    let mut receiver = Receiver::new();
    receiver.between_from(99, StreamId::Ordinary, Some("pekko://x/user/a"), Some("pekko://x/user/b"));
    receiver
  };
  let cases: [(&str, &dyn Fn() -> Receiver); 2] =
    [("before the handshake", &before_handshake), ("another UID", &other_uid)];
  for (origin, receiver) in cases {
    let mut receiver = receiver();
    for kind in [TableKind::ActorRef, TableKind::Manifest] {
      assert_eq!(receiver.tick_of(kind), None, "{origin}: {kind:?}");
    }
    let (from, to) = ("pekko://peer/user/c", "pekko://local/user/d");
    receiver.between(StreamId::Ordinary, Some(from), Some(to));
    for (kind, expected) in [(TableKind::ActorRef, [from, to].as_slice()), (TableKind::Manifest, &["m"])] {
      let table = receiver.tick_of(kind).expect("the current peer is offered a table");
      assert_eq!(entries(&table), expected.iter().map(|&entry| entry.to_owned()).collect(), "{origin}: {kind:?}");
    }
  }
}

/// The tables belong to the origin UID (`InboundCompressions.scala:122-146`). An earlier UID that is not
/// quarantined still gets a table when it sends (`InboundCompressions.scala:159-205`), and its entries stay
/// out of the table of the current one.
#[test]
fn an_earlier_incarnation_is_counted_on_its_own() {
  let mut receiver = Receiver::new();
  receiver.replace_peer();
  receiver.between_from(PEER, StreamId::Ordinary, Some("pekko://x/user/a"), Some("pekko://x/user/b"));
  receiver.user(StreamId::Ordinary, "new");
  receiver.association.on_timer(TimerKey::AdvertiseManifests);
  let mut offered = Vec::new();
  while let Some(message) = receiver.association.take_advertisement() {
    let CompressionMessage::Advertisement { table, .. } = message else { panic!("not a table: {message:?}") };
    offered.push((table.origin_uid(), entries(&table)));
  }
  let one = |manifest: &str| BTreeSet::from([manifest.to_owned()]);
  assert_eq!(offered, [(PEER + 1, one("new")), (PEER, one("m"))]);

  receiver.association.quarantine_peer();
  receiver.association.on_timer(TimerKey::AdvertiseManifests);
  let CompressionMessage::Advertisement { table, .. } =
    receiver.association.take_advertisement().expect("the table of the earlier UID is offered again")
  else {
    panic!("a tick offers a table")
  };
  assert_eq!(table.origin_uid(), PEER, "the quarantine is of the current UID only");
  assert_eq!(receiver.association.take_advertisement(), None);
}

#[test]
fn a_new_incarnation_of_the_peer_is_offered_only_what_it_sent() {
  let mut receiver = Receiver::new();
  receiver.user(StreamId::Ordinary, "a");
  receiver.replace_peer();
  assert_eq!(receiver.tick(), None, "the new incarnation sent nothing yet");
  receiver.user(StreamId::Ordinary, "b");
  assert_eq!(entries(&receiver.tick().expect("a table")), BTreeSet::from(["b".to_owned()]));
}

#[test]
fn a_quarantined_peer_is_offered_nothing() {
  let mut receiver = Receiver::new();
  receiver.user(StreamId::Ordinary, "before");
  assert!(receiver.tick().is_some());
  receiver.association.quarantine_peer();
  assert_eq!(receiver.tick(), None);
  receiver.user(StreamId::Ordinary, "after");
  assert_eq!(receiver.tick(), None);
}

// InboundCompressions.scala:129-146,159-179,193-205. A lookup starts an empty counter
// even when no association can yet receive its advertisement.
#[test]
fn compression_lookup_before_handshake_offers_only_the_looked_up_kind() {
  for (kind, other) in [(TableKind::ActorRef, TableKind::Manifest), (TableKind::Manifest, TableKind::ActorRef)] {
    let mut receiver = Receiver::unassociated();
    receiver.unknown_id(kind);
    receiver.handshake(StreamId::Control);
    assert_eq!(receiver.tick_of(other), None);
    assert!(entries(&receiver.tick_of(kind).expect("lookup before handshake")).is_empty());
    receiver.acknowledge(kind);
    assert_eq!(receiver.tick_of(kind), None);
  }
}

#[test]
fn compression_lookup_before_handshake_expires_at_the_next_tick() {
  for kind in [TableKind::ActorRef, TableKind::Manifest] {
    let mut receiver = Receiver::unassociated();
    receiver.unknown_id(kind);
    assert_eq!(receiver.tick_of(kind), None);
    receiver.handshake(StreamId::Control);
    assert_eq!(receiver.tick_of(kind), None);
  }
}

#[test]
fn compression_lookup_offers_an_empty_table_to_the_33rd_origin_before_the_tick() {
  for kind in [TableKind::ActorRef, TableKind::Manifest] {
    let mut receiver = Receiver::unassociated();
    for uid in PEER..=PEER + 32 {
      receiver.unknown_id_from(uid, kind);
    }
    receiver.peer = PEER + 32;
    receiver.handshake(StreamId::Control);
    let table = receiver.tick_of(kind).expect("the 33rd origin completed its handshake before the tick");
    assert!(table.dictionary().is_empty());
    receiver.acknowledge(kind);
    assert_eq!(receiver.tick_of(kind), None);

    receiver.peer = PEER;
    receiver.handshake(StreamId::Control);
    assert_eq!(receiver.tick_of(kind), None, "the tick expired the other origins");
  }
}

#[test]
fn compression_looks_up_both_kinds_before_dropping_an_ordinary_frame() {
  let mut header = Receiver::header(PEER, None, Some(HeaderRef::Compressed(0)));
  header.manifest = HeaderRef::Compressed(0);
  let frame = Receiver::frame(&header);
  for stream in [StreamId::Control, StreamId::Large, StreamId::Ordinary] {
    let mut receiver = Receiver::unassociated();
    assert_eq!(receiver.dropped(stream, &frame), Some(EnvelopeError::UnknownActorRef));
    receiver.handshake(StreamId::Control);
    for kind in [TableKind::ActorRef, TableKind::Manifest] {
      let offer = receiver.tick_of(kind);
      assert_eq!(offer.is_some(), stream == StreamId::Ordinary, "{stream:?}: {kind:?}");
      if let Some(table) = offer {
        assert!(table.dictionary().is_empty());
      }
    }
  }
}

#[test]
fn compression_tick_closes_both_counters_for_an_unconnected_origin() {
  let mut receiver = Receiver::unassociated();
  receiver.unknown_id(TableKind::ActorRef);
  receiver.unknown_id(TableKind::Manifest);
  assert_eq!(receiver.tick_of(TableKind::ActorRef), None);
  receiver.handshake(StreamId::Control);
  assert_eq!(receiver.tick(), None);
}

#[test]
fn compression_lookup_waits_for_its_own_timer_and_matching_origin() {
  let mut receiver = Receiver::unassociated();
  receiver.unknown_id(TableKind::Manifest);
  receiver.handshake_of(PEER + 1, StreamId::Control);
  assert_eq!(receiver.tick_of(TableKind::ActorRef), None);
  receiver.handshake(StreamId::Control);
  assert!(receiver.tick().expect("the manifest timer has not fired").dictionary().is_empty());
}

/// The variables of the spec that the public API shows.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  peer: u64,
  connected: bool,
  lane_running: bool,
  active_version: u8,
  advertising: bool,
  resends: u8,
  offered: BTreeSet<String>,
  sent: u8,
}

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
  history: Rc<RefCell<Vec<String>>>,
  differing: Rc<RefCell<BTreeSet<String>>>,
}

struct AdvertiseDriver {
  kind: TableKind,
  receiver: Receiver,
  sent: Option<CompressionTable<Arc<str>>>,
  log: Log,
}

impl AdvertiseDriver {
  fn observed(&self) -> Observed {
    let peer = self.receiver.association.state().peer_uid();
    let inbound = peer.map(|_| self.receiver.inbound(self.kind));
    let versions = inbound.map(InboundCompression::versions);
    let offered: BTreeSet<String> = inbound
      .and_then(InboundCompression::advertised)
      .map(|table| table.entries().iter().map(ToString::to_string).collect())
      .unwrap_or_default();
    if let Some(table) = &self.sent {
      assert_eq!(entries(table), offered, "the peer is sent the table that is on offer");
    }
    Observed {
      peer: peer.unwrap_or(self.receiver.peer),
      connected: peer.is_some(),
      lane_running: self.receiver.association.phase().is_running(),
      active_version: versions.map_or(0, |v| v.active().value()),
      advertising: versions.is_some_and(|v| v.is_advertising()),
      resends: versions.map_or(0, |v| v.resends()),
      offered,
      sent: self.sent.as_ref().map_or(0, |table| table.version().value()),
    }
  }
}

#[derive(Debug, Deserialize)]
struct ComparedState {
  #[serde(rename = "state")]
  observed: Observed,
  #[serde(skip)]
  log: Option<Log>,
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

impl ReplayDriver for AdvertiseDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.log.history.borrow_mut().push(action.to_owned());
    self.sent = None;
    match action {
      | "init" | "initIgnoresEarlyLookup" | "initRetainsEarlyLookup" => self.receiver = Receiver::unassociated(),
      | init if init.starts_with("init") => self.receiver = Receiver::new(),
      | "receiveBeforeHandshake" => self.receiver.unknown_id(self.kind),
      | "completeHandshake" => self.receiver.handshake(StreamId::Control),
      | "receiveFrame" => {
        let manifest = step.nondet_pick("frameManifest").expect("the step picks a manifest");
        let entry = String::deserialize(manifest.clone())?;
        match self.kind {
          // The path of a temporary actor stands for the manifest that is not counted.
          | TableKind::ActorRef if entry.is_empty() => {
            self.receiver.between(StreamId::Ordinary, None, Some("pekko://local@localhost:2551/temp/$a"));
          },
          | TableKind::ActorRef => self.receiver.between(StreamId::Ordinary, None, Some(&entry)),
          | TableKind::Manifest => self.receiver.user(StreamId::Ordinary, &entry),
        }
      },
      | "receiveUnknownId" => self.receiver.unknown_id(self.kind),
      | "receiveAck" => self.receiver.acknowledge(self.kind),
      | "tick" => self.sent = self.receiver.tick_of(self.kind),
      | "stopLane" => self.receiver.association.cancel(),
      | "startLane" => self.receiver.association.restart_lane(),
      | "replacePeer" => self.receiver.replace_peer(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(ComparedState { observed: self.observed(), log: Some(self.log.clone()) })
  }
}

impl State<AdvertiseDriver> for ComparedState {
  fn from_driver(driver: &AdvertiseDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for AdvertiseDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(kind: TableKind, init: &str) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = AdvertiseDriver { kind, receiver: Receiver::new(), sent: None, log: log.clone() };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_compression_advertise_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_compression_advertise {kind:?} {init}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_compression_advertise_contract.qnt".into(),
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
fn remote_compression_advertise_matches_quint_spec() {
  for kind in [TableKind::ActorRef, TableKind::Manifest] {
    let (outcome, log) = replay(kind, "init");
    if let Err(error) = outcome {
      panic!("{kind:?}: {:?} diverges on {:?}: {error:#}", log.history.borrow().last(), log.differing.borrow());
    }
    let history = log.history.borrow();
    for order in [
      &["receiveBeforeHandshake", "completeHandshake", "tick"][..],
      &["receiveBeforeHandshake", "tick", "completeHandshake", "tick"][..],
    ] {
      assert!(history.windows(order.len()).any(|actions| actions == order), "{kind:?}: missing {order:?}");
    }
    let expected = [
      "init",
      "receiveBeforeHandshake",
      "completeHandshake",
      "receiveAck",
      "receiveFrame",
      "receiveUnknownId",
      "replacePeer",
      "startLane",
      "stopLane",
      "tick",
    ];
    assert_eq!(history.iter().map(String::as_str).collect::<BTreeSet<_>>(), expected.into());
  }
}

/// Every walk below breaks one rule of the tick. The replay must stop there, and only on the fields
/// that the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_compression_advertise_rejects_each_mutant() {
  let offer = ["advertising", "offered", "sent"].as_slice();
  for (mutant, governed) in [
    ("initOffersToIdlePeer", offer),
    ("initResendsForever", &["activeVersion", "advertising", "offered", "resends", "sent"]),
    ("initRefreshesTableOnResend", &["offered"]),
    ("initCountsEmptyManifest", &["offered"]),
    ("initOffersWithoutLane", offer),
    ("initKeepsCountsOfEarlierPeer", offer),
    ("initIgnoresUnknownId", offer),
    ("initIgnoresEarlyLookup", &["advertising", "sent"]),
    ("initRetainsEarlyLookup", &["advertising", "sent"]),
  ] {
    for kind in [TableKind::ActorRef, TableKind::Manifest] {
      let (outcome, log) = replay(kind, mutant);
      assert!(outcome.is_err(), "{kind:?}: `{mutant}` agrees with the implementation");
      let differing = log.differing.borrow();
      let history = log.history.borrow();
      assert_eq!(history.last().map(String::as_str), Some("tick"), "{kind:?}: `{mutant}` diverges on {differing:?}");
      if matches!(mutant, "initIgnoresEarlyLookup" | "initRetainsEarlyLookup") {
        assert_eq!(*differing, BTreeSet::from(["advertising".to_owned(), "sent".to_owned()]), "{kind:?}: {mutant}");
      }
      assert!(!differing.is_empty(), "{kind:?}: `{mutant}` failed without a differing state");
      assert!(
        differing.iter().all(|field| governed.contains(&field.as_str())),
        "{kind:?}: `{mutant}` diverges on {differing:?}"
      );
    }
  }
}
