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

//! The order of the stages that a `Quarantined` takes through an inbound connection: tests over the
//! wire and the replay of `specs/remote_quarantine_notice.qnt`.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, result};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::CompressionMessage,
  connection::{InboundConnection, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::EnvelopeError,
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem,
  },
  quarantine::{Quarantined, ThisActorSystemQuarantinedEvent},
};
use fraktor_remote_kernel_domain::framing::{FrameLength, StreamId, TcpMagic};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const LOCAL_UID: u64 = 1;
const PEER: u64 = 10;
const OTHER_UID: u64 = 20;

/// The control stream of these tests carries no user message.
struct NoUserMessages;

impl RemoteSerializerPort<()> for NoUserMessages {
  type Error = ();

  fn identifier(&self, (): &()) -> u32 {
    99
  }

  fn manifest<'a>(&'a self, (): &'a ()) -> &'a str {
    ""
  }

  fn serialize(&self, (): &(), _: &mut dyn FnMut(&[u8])) -> result::Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Option<()> {
    panic!("a control message is not decoded by the user serializer")
  }
}

struct Discard;

impl HandshakeOutlet<()> for Discard {
  fn push(&mut self, _: OutboundItem<()>) {}
}

impl ControlSender for Discard {
  fn send_control(&mut self, _: HandshakeReply) {}

  fn send_compression(&mut self, _: &CompressionMessage) {}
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

/// The local system with the control stream of one peer.
struct System {
  association: ArteryAssociation<(), Discard, FakeTimer, FakeClock>,
  control: InboundConnection<NoUserMessages>,
}

impl System {
  fn new() -> Self {
    let clock = FakeClock::default();
    let association = ArteryAssociation::new(
      this_system(),
      address("peer", 2552),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
      AssociationState::new(),
      Discard,
      FakeTimer::new(clock.clone()),
      clock,
    );
    let control = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], NoUserMessages);
    let mut system = Self { association, control };
    system.receive(&TcpMagic::DEFAULT.connection_header(StreamId::Control));
    system
  }

  fn receive(&mut self, bytes: &[u8]) {
    assert_eq!(self.receive_reporting(bytes), Vec::new(), "every frame decodes");
  }

  /// Receives `bytes` and returns why frames were dropped.
  fn receive_reporting(&mut self, bytes: &[u8]) -> Vec<EnvelopeError> {
    let mut errors = Vec::new();
    self
      .control
      .receive(
        bytes,
        &mut self.association,
        OwnControlLane,
        |_, ()| panic!("no user message was sent"),
        |error| errors.push(error),
      )
      .expect("well-formed framing");
    errors
  }

  fn handshake(&mut self, uid: u64) {
    let request = HandshakeMessage::Request(HandshakeReq::new(peer(uid), address("local", 2551)));
    self.receive(&ControlCodec::encode(&request, uid).expect("an encodable request"));
    assert_eq!(self.association.state().peer_uid(), Some(uid));
  }

  /// Receives a `Quarantined` of `origin` that names `to`, and takes what was published.
  fn notice(&mut self, origin: u64, to: UniqueAddress) -> Vec<ThisActorSystemQuarantinedEvent> {
    let notice = Quarantined::new(peer(origin), to);
    self.receive(&ControlCodec::encode_quarantined(&notice, origin).expect("an encodable notice"));
    self.control.take_quarantined_events()
  }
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
  let quarantined_again_known = || {
    let mut system = quarantined();
    system.handshake(PEER);
    system
  };
  for (case, mut system, origin, seen) in [
    ("new", new(), PEER, false),
    ("known", known(), PEER, true),
    ("known, other UID", known(), OTHER_UID, false),
    ("quarantined", quarantined(), PEER, false),
    ("quarantined, handshake", quarantined_again_known(), PEER, false),
  ] {
    let expected = if seen { vec![event_of(origin)] } else { Vec::new() };
    assert_eq!(system.notice(origin, this_system()), expected, "{case}");
    assert_eq!(system.control.take_quarantined_events(), Vec::new(), "{case}: an event is taken once");
  }
}

/// Decoding comes first, so a payload that does not decode is reported whatever its origin.
#[test]
fn a_notice_is_decoded_before_its_origin_is_checked() {
  let mut frame =
    ControlCodec::encode_quarantined(&Quarantined::new(peer(PEER), this_system()), PEER).expect("an encodable notice");
  frame.pop();
  let length = u32::try_from(frame.len() - FrameLength::WIDTH).expect("a short frame");
  frame[..FrameLength::WIDTH].copy_from_slice(&FrameLength::encode_header(length));

  let mut system = System::new();
  for case in ["new", "known"] {
    let errors = system.receive_reporting(&frame);
    assert_eq!(errors, [EnvelopeError::InvalidControlPayload], "{case}");
    assert_eq!(system.control.take_quarantined_events(), Vec::new(), "{case}");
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
    system.receive(&ControlCodec::encode_quarantined(&notice, envelope).expect("an encodable notice"));
    let expected = if seen { vec![event_of(message)] } else { Vec::new() };
    assert_eq!(system.control.take_quarantined_events(), expected, "envelope {envelope}, message {message}");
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
    let expected = if seen { vec![event_of(PEER)] } else { Vec::new() };
    assert_eq!(system.notice(PEER, to.clone()), expected, "{to:?}");
  }
}

/// The part of the spec's state that the public API shows.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  peer: u64,
  retired: BTreeSet<u64>,
  outcome: String,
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

impl State<NoticeDriver> for ComparedState {
  fn from_driver(driver: &NoticeDriver) -> Result<Self> {
    let state = driver.system.association.state();
    let observed = Observed {
      peer: state.peer_uid().unwrap_or(0),
      retired: state.retired().clone(),
      outcome: driver.outcome.to_owned(),
    };
    Ok(Self { observed, log: Some(driver.log.clone()) })
  }
}

fn pick<'de, T: Deserialize<'de>>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  T::deserialize(value.clone()).expect("a UID or a target")
}

impl Driver for NoticeDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> Result {
    let action = step.action_taken.as_str();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    self.outcome = "none";
    match action {
      | init if init.starts_with("init") => self.system = System::new(),
      | "receiveHandshake" => self.system.handshake(pick(step, "handshakeUid")),
      | "quarantinePeer" => self.system.association.quarantine_peer(),
      | "receiveNotice" => {
        let to = match pick::<String>(step, "target").as_str() {
          | "thisSystem" => this_system(),
          | "earlierIncarnation" => UniqueAddress::new(address("local", 2551), LOCAL_UID + 1),
          | "otherAddress" => UniqueAddress::new(address("other", 2551), LOCAL_UID),
          | other => panic!("the driver does not know the target `{other}`"),
        };
        let origin = pick(step, "noticeUid");
        self.outcome = match self.system.notice(origin, to).as_slice() {
          | [] => "ignored",
          | [event] => {
            assert_eq!(event, &event_of(origin));
            "published"
          },
          | events => panic!("one notice led to {events:?}"),
        };
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = NoticeDriver { system: System::new(), outcome: "none", log: log.clone() };
  let config = Config {
    test_name: format!("remote_quarantine_notice {init}"),
    gen_config: RunConfig {
      spec: "specs/remote_quarantine_notice.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: None,
      max_samples: Some(200),
      max_steps: Some(20),
      seed: "0x446".to_owned(),
    },
  };
  (run_test(driver, config), log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_quarantine_notice_matches_quint_spec() {
  let (outcome, log) = replay("init");
  if let Err(error) = outcome {
    panic!("`{}` diverges on {:?}: {error:#}", log.action.borrow(), log.compared.borrow());
  }
  let expected = ["init", "quarantinePeer", "receiveHandshake", "receiveNotice"];
  assert_eq!(*log.actions.borrow(), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at a notice, and only on its outcome.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_quarantine_notice_rejects_each_mutant() {
  for (mutant, implementation, spec) in [
    ("initBreaksKnownOriginRule", "ignored", "published"),
    ("initBreaksQuarantineRule", "ignored", "published"),
    ("initBreaksTargetRule", "ignored", "published"),
    ("initBreaksPublication", "published", "ignored"),
  ] {
    let (outcome, log) = replay(mutant);
    assert!(outcome.is_err(), "`{mutant}` agrees with the implementation");
    assert_eq!(*log.action.borrow(), "receiveNotice", "`{mutant}`");
    let compared = log.compared.borrow();
    let (actual, expected) = compared.as_ref().expect("the replay compared a state");
    assert_eq!((actual.outcome.as_str(), expected.outcome.as_str()), (implementation, spec), "`{mutant}`");
    assert_eq!((actual.peer, &actual.retired), (expected.peer, &expected.retired), "`{mutant}`");
  }
}
