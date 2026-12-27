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

//! Replay of `specs/interface/remote_message_serializer_contract.qnt` on two connections that carry
//! messages with the real [`MessageSerializer`] of an actor system (#2803).

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_selection::{ActorSelectionMessage, SelectionPathElement},
    actor_system::WeakActorSystem,
    Kill, PoisonPill,
  },
  dispatch::SystemMessage,
  message::Message,
  routing::router_config::{PoolKind, RouterConfig},
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::InboundSampling,
  connection::{InboundConnection, InboundEvent, OutboundConnection, OwnControlLane},
  control::{ControlCodec, HandshakeReq},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef, OutboundEnvelope},
  handshake::{
    ArteryAssociation, AssociationState, HandshakeMessage, HandshakeOutlet, HandshakeTransportSettings, OutboundItem,
  },
  serialization::MessageSerializer,
};
use fraktor_remote_kernel_domain::framing::{FrameLength, StreamId, TcpMagic};
use fraktor_remote_port::RemoteTransportPort;
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use crate::{
  local, peer,
  support::{drive, is_cache_mode, replay_cached, start_system, Picks, Replayed},
  Discard, PEER,
};

const MAXIMUM_PAYLOAD: usize = 1024;

struct Unbound;

fn nested(options: usize) -> Message {
  (0..options).fold(Message::new(Kill), |inner, _| Message::new(Some(inner)))
}

/// The message that a name of the spec stands for. Text differs in length from one message to the
/// next, so a buffer that is not emptied shows.
fn message(name: &str, number: usize) -> Message {
  match name {
    | "text" => Message::new(text(number)),
    | "kill" => Message::new(Kill),
    | "poisonPill" => Message::new(PoisonPill),
    | "selection" => {
      let elements = vec![SelectionPathElement::Parent, SelectionPathElement::ChildName("a".to_owned())];
      Message::new(ActorSelectionMessage::new(Message::new(text(number)), elements, false))
    },
    | "systemMessage" => Message::new(SystemMessage::Suspend),
    | "nested" => nested(31),
    | "nestedTooDeep" => nested(32),
    | "unbound" => Message::new(Unbound),
    | "poolWithoutManifest" => Message::new(RouterConfig::new(PoolKind::SmallestMailbox, 1)),
    | "addressWithoutHost" => Message::new(Address::new("pekko", "local")),
    | "oversizedText" => Message::new("x".repeat(MAXIMUM_PAYLOAD + 1)),
    | other => panic!("the spec has no message `{other}`"),
  }
}

fn text(number: usize) -> String {
  "x".repeat(MAXIMUM_PAYLOAD / (number + 1))
}

/// The name of a delivered message, whose content must be that of the message sent as `number`.
fn name_of(message: &Message, number: usize) -> String {
  let is_sent_text = |message: &Message| message.downcast_ref::<String>() == Some(&text(number));
  let mut depth = 0;
  let mut inner = message.clone();
  while let Some(next) = inner.downcast_ref::<Option<Message>>().cloned() {
    inner = next.expect("the replay sends no empty option");
    depth += 1;
  }
  let selected =
    |selection: &ActorSelectionMessage| is_sent_text(selection.message()) && selection.elements().len() == 2;
  let name = match depth {
    | 31 if inner.is::<Kill>() => "nested",
    | 0 if inner.is::<Kill>() => "kill",
    | 0 if inner.is::<PoisonPill>() => "poisonPill",
    | 0 if is_sent_text(&inner) => "text",
    | 0 if inner.downcast_ref::<ActorSelectionMessage>().is_some_and(selected) => "selection",
    | 0 if matches!(inner.downcast_ref::<SystemMessage>(), Some(SystemMessage::Suspend)) => "systemMessage",
    | _ => panic!("delivered {message:?} below {depth} options"),
  };
  name.to_owned()
}

impl HandshakeOutlet<Message> for Discard {
  fn push(&mut self, _: OutboundItem<Message>) {}
}

/// The bytes of the last write.
#[derive(Default)]
struct Wire(Vec<u8>);

impl RemoteTransportPort for Wire {
  fn write(&mut self, bytes: &[u8]) {
    self.0 = bytes.to_vec();
  }

  fn close(&mut self) {}
}

type Outbound = OutboundConnection<Message, Wire, MessageSerializer>;

struct Harness {
  system: WeakActorSystem,
  association: ArteryAssociation<Message, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  outbound: Outbound,
  inbound: InboundConnection<Message, MessageSerializer>,
  /// The frame between the two, and the header it was written with.
  frame: Option<(Vec<u8>, EnvelopeHeader)>,
  sent: usize,
  attempts: usize,
  received: String,
}

impl Harness {
  fn new(system: WeakActorSystem) -> Self {
    let serializer = || MessageSerializer::new(system.clone(), MAXIMUM_PAYLOAD);
    let clock = FakeClock::default();
    let mut sampling = InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone());
    let mut association = ArteryAssociation::new(
      local(),
      peer().address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      AssociationState::new(),
      Discard,
      FakeTimer::new(clock.clone()),
      clock,
    );
    let mut inbound = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], serializer());
    let request = HandshakeMessage::Request(HandshakeReq::new(peer(), local().address().clone()));
    let request = ControlCodec::encode(&request, PEER).expect("an encodable request");
    for bytes in [TcpMagic::DEFAULT.connection_header(StreamId::Ordinary).to_vec(), request] {
      inbound
        .receive(&bytes, &mut association, &mut sampling, OwnControlLane, |_| panic!("no event yet"))
        .expect("valid frames");
    }
    let outbound = OutboundConnection::new(Wire::default(), serializer(), TcpMagic::DEFAULT, StreamId::Ordinary, PEER);
    Self {
      system,
      association,
      sampling,
      outbound,
      inbound,
      frame: None,
      sent: 0,
      attempts: 0,
      received: String::new(),
    }
  }

  fn send(&mut self, name: &str) {
    self.attempts += 1;
    self.received.clear();
    let dropped = self.outbound.dropped_messages();
    self.outbound.push(OutboundItem::User(OutboundEnvelope::new(message(name, self.attempts))));
    if self.outbound.dropped_messages() == dropped {
      let frame = self.outbound.transport().0.clone();
      let (header, _) = EnvelopeHeader::decode(&frame[FrameLength::WIDTH..]).expect("a written header");
      self.frame = Some((frame, header));
      self.sent += 1;
    }
  }

  fn receive(&mut self, damage: &str) {
    let (mut frame, mut header) = self.frame.take().expect("the spec has a frame");
    match damage {
      | "nothing" => {},
      | "identifier" => header.serializer = 4711,
      | "manifest" => header.manifest = HeaderRef::Literal("ZZ".into()),
      | other => panic!("unknown damage `{other}`"),
    }
    if damage != "nothing" {
      frame = with_header(&frame, &header);
    }
    let number = self.attempts;
    let mut outcomes = Vec::new();
    let received =
      self.inbound.receive(&frame, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message, .. } => outcomes.push(name_of(&message, number)),
        | InboundEvent::Dropped(EnvelopeError::InvalidUserPayload) => outcomes.push("refused".to_owned()),
        | InboundEvent::Dropped(error) => panic!("the envelope decodes: {error:?}"),
        | InboundEvent::Refused { .. } | InboundEvent::System { .. } | InboundEvent::ThisActorSystemQuarantined(_) => {
          panic!("the peer is admitted")
        },
      });
    received.expect("well-formed framing");
    assert_eq!(outcomes.len(), 1, "one frame has one outcome: {outcomes:?}");
    self.received = outcomes.remove(0);
  }
}

fn with_header(frame: &[u8], header: &EnvelopeHeader) -> Vec<u8> {
  let envelope = &frame[FrameLength::WIDTH..];
  let (_, payload) = EnvelopeHeader::decode(envelope).expect("a written header");
  let mut body = Vec::new();
  header.encode(&mut body).expect("an encodable header");
  body.extend_from_slice(&envelope[payload..]);
  let size = u32::try_from(body.len()).expect("a short envelope");
  [FrameLength::encode_header(size).as_slice(), &body].concat()
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | init if init.starts_with("init") => *self = Self::new(self.system.clone()),
      | "send" => self.send(&picks.get::<String>("name")),
      | "receive" => self.receive(&picks.get::<String>("damage")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let (serializer, manifest) = match &self.frame {
      | Some((_, header)) => match &header.manifest {
        | HeaderRef::Literal(manifest) => (header.serializer, manifest.as_ref()),
        | other => panic!("no table is in use: {other:?}"),
      },
      | None => (0, ""),
    };
    json!({ "wire": {
      "header": { "serializer": serializer, "manifest": manifest },
      "sent": self.sent,
      "dropped": self.outbound.dropped_messages(),
      "received": self.received,
    } })
  }
}

fn config(init: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_message_serializer {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_message_serializer_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(200),
      max_steps: Some(25),
      seed: "0x2803".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_message_serializer_matches_quint_spec() {
  let system = start_system();
  let (driver, log) = drive("init", Harness::new(system.downgrade()));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_message_serializer/init")
  } else {
    run_test(driver, config("init"))
  };
  let actions = log.assert_followed(outcome);
  system.terminate();
  assert_eq!(actions, ["init", "receive", "send"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and only on
/// what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_message_serializer_rejects_each_mutant() {
  let system = start_system();
  for (init, action, governed) in [
    ("initSendsTheUnserializable", "send", ["wire.sent", "wire.dropped", "wire.header"].as_slice()),
    ("initNamesEveryManifest", "send", &["wire.header.manifest"]),
    ("initIgnoresTheIdentifier", "receive", &["wire.received"]),
    ("initIgnoresTheManifest", "receive", &["wire.received"]),
    ("initNestsWithoutBound", "receive", &["wire.received"]),
  ] {
    let (driver, log) = drive(init, Harness::new(system.downgrade()));
    let entry_id = format!("remote_message_serializer/{init}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init)) };
    log.assert_rejected(outcome, &[action], governed);
  }
  system.terminate();
}
