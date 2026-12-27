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

//! The order of the stages that `Quarantined` and the tables for compression take through an inbound
//! connection: tests over the wire and the replay of `specs/interface/remote_quarantine_notice_contract.qnt`.

use std::borrow::Cow;
use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc, result, result::Result as PortResult};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, CompressionTable, InboundSampling, TableKind},
  connection::{InboundConnection, InboundEvent, InboundMessage, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::EnvelopeError,
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem, RefusedOrigin,
  },
  quarantine::{Quarantined, ThisActorSystemQuarantinedEvent},
};
use fraktor_remote_kernel_domain::{
  compression_table::TableVersion,
  framing::{FrameLength, StreamId, TcpMagic},
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const LOCAL_UID: u64 = 1;
const PEER: u64 = 10;
const OTHER_UID: u64 = 20;

/// No stream of these tests carries a user message.
struct NoUserMessages;

impl RemoteSerializerPort<()> for NoUserMessages {
  type Error = ();

  fn identifier(&self, (): &()) -> PortResult<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, (): &'a ()) -> PortResult<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(""))
  }

  fn serialize(&self, (): &(), _: &mut dyn FnMut(&[u8])) -> result::Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Option<()> {
    panic!("a control message is not decoded by the user serializer")
  }
}

/// Counts the tables that this system acknowledged.
#[derive(Default)]
struct Acknowledged(usize);

impl HandshakeOutlet<()> for Acknowledged {
  fn push(&mut self, _: OutboundItem<()>) {}
}

impl ControlSender for Acknowledged {
  fn send_control(&mut self, _: HandshakeReply) {}

  fn send_compression(&mut self, message: &CompressionMessage) {
    assert!(matches!(message, CompressionMessage::Ack { .. }), "{message:?}");
    self.0 += 1;
  }
}

fn address(system: &str, port: u16) -> Address {
  Address::with_host_port("pekko", system, "localhost", port)
}

fn this_system() -> UniqueAddress {
  UniqueAddress::new(address("local", 2551), LOCAL_UID)
}

fn peer(uid: u64) -> UniqueAddress {
  UniqueAddress::new(address("peer", 2552), uid)
}

const STREAMS: [StreamId; 3] = [StreamId::Control, StreamId::Ordinary, StreamId::Large];

/// What one frame led to.
#[derive(Debug, Default, PartialEq)]
struct Received {
  events: Vec<ThisActorSystemQuarantinedEvent>,
  refused: Vec<(InboundMessage<()>, u64, RefusedOrigin)>,
  dropped: Vec<EnvelopeError>,
  acknowledged: usize,
}

/// The local system with the streams of one peer.
struct System {
  association: ArteryAssociation<(), Acknowledged, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  streams: [InboundConnection<(), NoUserMessages>; 3],
  tables: u8,
}

impl System {
  fn new() -> Self {
    let clock = FakeClock::default();
    let sampling = InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone());
    let association = ArteryAssociation::new(
      this_system(),
      address("peer", 2552),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
      AssociationState::new(),
      Acknowledged::default(),
      FakeTimer::new(clock.clone()),
      clock,
    );
    let streams = STREAMS.map(|_| InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], NoUserMessages));
    let mut system = Self { association, sampling, streams, tables: 0 };
    for stream in STREAMS {
      assert_eq!(system.receive_on(stream, &TcpMagic::DEFAULT.connection_header(stream)), Received::default());
    }
    system
  }

  fn receive_on(&mut self, stream: StreamId, bytes: &[u8]) -> Received {
    let connection = STREAMS.iter().position(|&known| known == stream).expect("one of the streams");
    let mut received = Received::default();
    let before = self.association.outlet().0;
    self.streams[connection]
      .receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => panic!("no user message was sent"),
        | InboundEvent::Refused { envelope, message, origin } => {
          received.refused.push((message, envelope.header().origin_uid, origin));
        },
        | InboundEvent::Dropped(error) => received.dropped.push(error),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => received.events.push(event),
      })
      .expect("well-formed framing");
    received.acknowledged = self.association.outlet().0 - before;
    received
  }

  fn handshake(&mut self, uid: u64) {
    let request = HandshakeMessage::Request(HandshakeReq::new(peer(uid), address("local", 2551)));
    let frame = ControlCodec::encode(&request, uid).expect("an encodable request");
    assert_eq!(self.receive_on(StreamId::Control, &frame), Received::default());
    assert_eq!(self.association.state().peer_uid(), Some(uid));
  }

  /// Receives a `Quarantined` of `origin` that names `to`.
  fn notice(&mut self, origin: u64, stream: StreamId, to: UniqueAddress) -> Received {
    self.receive_on(stream, &frame_of(&Quarantined::new(peer(origin), to), origin))
  }

  /// Receives a table of `origin` that is newer than all before it.
  fn table(&mut self, origin: u64, stream: StreamId) -> (CompressionMessage, Received) {
    self.tables += 1;
    let version = TableVersion::new(self.tables).expect("a valid version");
    let table = CompressionTable::new(LOCAL_UID, version, vec![("m".into(), 0)]);
    let message = CompressionMessage::Advertisement { kind: TableKind::Manifest, from: peer(origin), table };
    let frame = ControlCodec::encode_compression(&message, origin).expect("an encodable table");
    (message, self.receive_on(stream, &frame))
  }
}

fn frame_of(notice: &Quarantined, origin: u64) -> Vec<u8> {
  ControlCodec::encode_quarantined(notice, origin).expect("an encodable notice")
}

fn published(event: ThisActorSystemQuarantinedEvent) -> Received {
  Received { events: vec![event], ..Received::default() }
}

fn refused(message: InboundMessage<()>, uid: u64, origin: RefusedOrigin) -> Received {
  Received { refused: vec![(message, uid, origin)], ..Received::default() }
}

fn event_of(origin: u64) -> ThisActorSystemQuarantinedEvent {
  ThisActorSystemQuarantinedEvent::new(this_system(), peer(origin))
}

/// The observer sees what passes the stages before it (`ArteryTransport.scala:591-599,981-992`,
/// `Handshake.scala:318-335`, `InboundQuarantineCheck.scala:43-76`).
#[test]
fn the_observer_comes_after_the_origin_checks() {
  let new = System::new;
  let known = || {
    let mut system = new();
    system.handshake(PEER);
    system
  };
  let quarantined = || {
    let mut system = known();
    system.association.quarantine_peer();
    system
  };
  let restarted = || {
    let mut system = known();
    system.handshake(OTHER_UID);
    system
  };
  let quarantined_restarted = || {
    let mut system = quarantined();
    system.handshake(OTHER_UID);
    system
  };
  let quarantined_again_known = || {
    let mut system = quarantined();
    system.handshake(PEER);
    system
  };
  for (case, mut system, origin, refusal) in [
    ("new", new(), PEER, Some(RefusedOrigin::Unknown)),
    ("known", known(), PEER, None),
    ("known, other UID", known(), OTHER_UID, Some(RefusedOrigin::Unknown)),
    ("quarantined", quarantined(), PEER, Some(RefusedOrigin::Quarantined)),
    ("quarantined, handshake", quarantined_again_known(), PEER, Some(RefusedOrigin::Quarantined)),
    ("restarted, current UID", restarted(), OTHER_UID, None),
    ("restarted, earlier UID", restarted(), PEER, None),
    ("quarantined and restarted, earlier UID", quarantined_restarted(), PEER, Some(RefusedOrigin::Quarantined)),
    ("quarantined and restarted, current UID", quarantined_restarted(), OTHER_UID, None),
  ] {
    for stream in STREAMS {
      let observed = stream == StreamId::Control;
      let notice = InboundMessage::Quarantined(Quarantined::new(peer(origin), this_system()));
      let expected = match refusal {
        | Some(reason) => refused(notice, origin, reason),
        | None if observed => published(event_of(origin)),
        | None => Received::default(),
      };
      assert_eq!(system.notice(origin, stream, this_system()), expected, "{case} on {stream:?}");

      let (table, received) = system.table(origin, stream);
      let expected = match refusal {
        | Some(reason) => refused(InboundMessage::Compression(table), origin, reason),
        // Only the current UID shares its tables (`ArteryTransport.scala:531-533`).
        | None => {
          let current = system.association.state().peer_uid() == Some(origin);
          Received { acknowledged: usize::from(observed && current), ..Received::default() }
        },
      };
      assert_eq!(received, expected, "a table: {case} on {stream:?}");
    }
  }
}

/// The envelope decoder checks the payload of a control message, before the handshake and the origin are
/// looked at.
#[test]
fn the_envelope_decoder_drops_a_control_payload_that_does_not_decode() {
  let mut frame = frame_of(&Quarantined::new(peer(PEER), this_system()), PEER);
  frame.pop();
  let length = u32::try_from(frame.len() - FrameLength::WIDTH).expect("a short frame");
  frame[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(length));

  let mut system = System::new();
  for case in ["new", "known"] {
    let expected = Received { dropped: vec![EnvelopeError::InvalidControlPayload], ..Received::default() };
    assert_eq!(system.receive_on(StreamId::Control, &frame), expected, "{case}");
    system.handshake(PEER);
  }
}

/// The origin is the UID of the envelope (`Handshake.scala:330-335`). The event names the sender that
/// the message holds (`ArteryTransport.scala:591-599`).
#[test]
fn the_origin_is_the_uid_of_the_envelope() {
  let mut system = System::new();
  system.handshake(PEER);
  for (envelope, message, seen) in [(PEER, OTHER_UID, true), (OTHER_UID, PEER, false)] {
    let notice = Quarantined::new(peer(message), this_system());
    let received = system.receive_on(StreamId::Control, &frame_of(&notice, envelope));
    let expected = if seen {
      published(event_of(message))
    } else {
      refused(InboundMessage::Quarantined(notice), envelope, RefusedOrigin::Unknown)
    };
    assert_eq!(received, expected, "envelope {envelope}, message {message}");
  }
}

#[test]
fn the_observer_publishes_for_this_system_only() {
  let mut system = System::new();
  system.handshake(PEER);
  for (to, seen) in [
    (UniqueAddress::new(address("local", 2551), LOCAL_UID + 1), false),
    (UniqueAddress::new(address("other", 2551), LOCAL_UID), false),
    (this_system(), true),
  ] {
    let expected = if seen { published(event_of(PEER)) } else { Received::default() };
    assert_eq!(system.notice(PEER, StreamId::Control, to.clone()), expected, "{to:?}");
  }
}

/// The spec's state as the public API and the last message show it.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  peer: u64,
  known: BTreeSet<u64>,
  retired: BTreeSet<u64>,
  outcome: String,
  origin: u64,
  stream: String,
  for_this_system: bool,
}

/// The message that the system received last, if the last action was one.
#[derive(Clone, Copy)]
struct LastMessage {
  origin: u64,
  stream: StreamId,
  for_this_system: bool,
}

impl LastMessage {
  const NONE: Self = Self { origin: 0, stream: StreamId::Control, for_this_system: false };

  fn stream_name(self) -> &'static str {
    match self.stream {
      | StreamId::Control => "control",
      | StreamId::Ordinary => "ordinary",
      | StreamId::Large => "large",
    }
  }
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  action: Rc<RefCell<String>>,
  /// The implementation's state at the last comparison and the one of the spec.
  compared: Rc<RefCell<Option<(Observed, Observed)>>>,
}

struct NoticeDriver {
  system: System,
  outcome: &'static str,
  last: LastMessage,
  log: Log,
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
    let (implementation, spec) = if self.log.is_some() { (self, other) } else { (other, self) };
    if let Some(log) = &implementation.log {
      *log.compared.borrow_mut() = Some((implementation.observed.clone(), spec.observed.clone()));
    }
    implementation.observed == spec.observed
  }
}

fn pick<'de, T: Deserialize<'de>>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).expect("a UID or a target")
}

fn stream(step: &dyn StepView, name: &str) -> StreamId {
  match pick::<String>(step, name).as_str() {
    | "control" => StreamId::Control,
    | "ordinary" => StreamId::Ordinary,
    | "large" => StreamId::Large,
    | other => panic!("the driver does not know the stream `{other}`"),
  }
}

/// The word of the spec for what one message led to.
fn outcome_of(received: &Received) -> &'static str {
  assert_eq!(received.dropped, [], "the message decodes");
  match (received.events.as_slice(), received.refused.as_slice(), received.acknowledged) {
    | ([], [], 0) => "ignored",
    | ([_], [], 0) => "published",
    | ([], [], 1) => "applied",
    | ([], [(_, _, RefusedOrigin::Unknown)], 0) => "unknown",
    | ([], [(_, _, RefusedOrigin::Quarantined)], 0) => "quarantined",
    | _ => panic!("one message led to {received:?}"),
  }
}

impl ReplayDriver for NoticeDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    self.last = LastMessage::NONE;
    self.outcome = match action {
      | init if init.starts_with("init") => {
        self.system = System::new();
        "none"
      },
      | "receiveHandshake" => {
        self.system.handshake(pick(step, "handshakeUid"));
        "none"
      },
      | "quarantinePeer" => {
        self.system.association.quarantine_peer();
        "none"
      },
      | "receiveNotice" => {
        let to = match pick::<String>(step, "target").as_str() {
          | "thisSystem" => this_system(),
          | "earlierIncarnation" => UniqueAddress::new(address("local", 2551), LOCAL_UID + 1),
          | "otherAddress" => UniqueAddress::new(address("other", 2551), LOCAL_UID),
          | other => panic!("the driver does not know the target `{other}`"),
        };
        let (origin, stream) = (pick(step, "noticeUid"), stream(step, "noticeStream"));
        self.last = LastMessage { origin, stream, for_this_system: to == this_system() };
        outcome_of(&self.system.notice(origin, stream, to))
      },
      | "receiveTable" => {
        let (origin, stream) = (pick(step, "tableUid"), stream(step, "tableStream"));
        self.last = LastMessage { origin, stream, for_this_system: true };
        let (_, received) = self.system.table(origin, stream);
        outcome_of(&received)
      },
      | other => panic!("the driver does not know the action `{other}`"),
    };
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let state = self.system.association.state();
    let observed = Observed {
      peer: state.peer_uid().unwrap_or(0),
      known: state.known().clone(),
      retired: state.retired().clone(),
      outcome: self.outcome.to_owned(),
      origin: self.last.origin,
      stream: self.last.stream_name().to_owned(),
      for_this_system: self.last.for_this_system,
    };
    Ok(ComparedState { observed, log: Some(self.log.clone()) })
  }
}

impl State<NoticeDriver> for ComparedState {
  fn from_driver(driver: &NoticeDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for NoticeDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = NoticeDriver { system: System::new(), outcome: "none", last: LastMessage::NONE, log: log.clone() };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_quarantine_notice_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_quarantine_notice {init}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_quarantine_notice_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(200),
          max_steps: Some(20),
          seed: "0x446".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_quarantine_notice_matches_quint_spec() {
  let (outcome, log) = replay("init");
  if let Err(error) = outcome {
    panic!("`{}` diverges on {:?}: {error:#}", log.action.borrow(), log.compared.borrow());
  }
  let expected = ["init", "quarantinePeer", "receiveHandshake", "receiveNotice", "receiveTable"];
  assert_eq!(*log.actions.borrow(), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at a message the rule is about, and only on its
/// outcome.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_quarantine_notice_rejects_each_mutant() {
  let any = ["receiveNotice", "receiveTable"].as_slice();
  let notice = ["receiveNotice"].as_slice();
  let seen = ["published", "applied"].as_slice();
  let refused = ["unknown", "quarantined"].as_slice();
  for (mutant, actions, implementation, spec) in [
    ("initBreaksKnownOriginRule", any, ["unknown"].as_slice(), ["published", "applied", "ignored"].as_slice()),
    ("initForgetsEarlierPeer", any, &["published", "ignored"], &["unknown"]),
    ("initTakesTableOfEarlierPeer", &["receiveTable"], &["ignored"], &["applied"]),
    ("initBreaksQuarantineRule", any, &["quarantined"], &["published", "applied", "ignored"]),
    ("initBreaksTargetRule", notice, &["ignored"], &["published"]),
    ("initBreaksPublication", notice, &["published"], &["ignored"]),
    ("initBreaksStreamRule", any, &["ignored"], seen),
    ("initBreaksRefusal", any, refused, &["ignored"]),
    ("initBreaksReason", any, &["quarantined"], &["unknown"]),
  ] {
    let (outcome, log) = replay(mutant);
    assert!(outcome.is_err(), "`{mutant}` agrees with the implementation");
    assert!(actions.contains(&log.action.borrow().as_str()), "`{mutant}` diverges at {:?}", log.action.borrow());
    let compared = log.compared.borrow();
    let (actual, expected) = compared.as_ref().expect("the replay compared a state");
    let outcomes = (actual.outcome.as_str(), expected.outcome.as_str());
    assert!(implementation.contains(&outcomes.0) && spec.contains(&outcomes.1), "`{mutant}` diverges on {outcomes:?}");
    assert_eq!(&Observed { outcome: expected.outcome.clone(), ..actual.clone() }, expected, "`{mutant}`");
  }
}
