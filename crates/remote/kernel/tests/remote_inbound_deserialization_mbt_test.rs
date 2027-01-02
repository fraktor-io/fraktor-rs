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

//! The replay of `specs/interface/remote_inbound_deserialization_contract.qnt`: a user message is decoded before its
//! origin is checked, and delivered only after (#446, #1471). Ids are resolved on the ordinary stream
//! only.

use std::borrow::Cow;
use std::{cell::RefCell, collections::BTreeSet, mem::take, path::Path, rc::Rc};

use fraktor_actor_domain::actor::Address;
use fraktor_remote_domain::{
  envelope_header::FixedHeader,
  framing::{FrameLength, StreamId, TcpMagic},
};
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, InboundSampling},
  connection::{InboundConnection, InboundEvent, InboundMessage, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem, RefusedOrigin,
  },
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

mod message_serializer {
  mod actor_ref_data_replay;
  mod fallback_replay;
  mod misc_replay;
  mod protobuf_replay;
  mod replay;
  mod throwable_replay;
}

mod resolve_cache {
  mod pool_replay;
  mod replay;
}

mod support {
  mod bound_error;
  mod failure_setup;
  mod quint_replay;
  mod serializing_system;
  mod unbound_error;

  pub(super) use bound_error::BoundError;
  pub(super) use failure_setup::failure_setup;
  pub(super) use quint_replay::{
    drive, is_cache_mode, replay_cached, ComparedState, Log, Picks, ReplayDriver, Replayed,
  };
  pub(super) use serializing_system::{start_system, start_system_with};
  pub(super) use unbound_error::UnboundError;
}

const PEER: u64 = 1;
const STRANGER: u64 = 3;
const RECIPIENT: &str = "pekko://local@localhost:2551/user/a";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct DecodeCall {
  serializer: u32,
  manifest: String,
  bytes: Vec<u8>,
}

/// Strings with serializer `99` and manifest `s`. Every request to decode is recorded.
#[derive(Clone, Default)]
struct RecordingSerializer(Rc<RefCell<Vec<DecodeCall>>>);

impl RemoteSerializerPort<String> for RecordingSerializer {
  type Error = ();

  fn identifier(&self, _: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, _: &String, _: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    self.0.borrow_mut().push(DecodeCall { serializer, manifest: manifest.to_owned(), bytes: bytes.to_vec() });
    (serializer == 99 && manifest == "s").then(|| String::from_utf8(bytes.to_vec()).ok()).flatten().ok_or(())
  }
}

struct Discard;

impl HandshakeOutlet<String> for Discard {
  fn push(&mut self, _: OutboundItem<String>) {}
}

impl ControlSender for Discard {
  fn send_control(&mut self, _: HandshakeReply) {}

  fn send_compression(&mut self, _: &CompressionMessage) {}
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Refusal {
  message: String,
  reason: String,
}

/// What one chunk led to.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct Observation {
  calls: Vec<DecodeCall>,
  dropped: Vec<String>,
  delivered: Vec<String>,
  refused: Vec<Refusal>,
}

/// The variables of the spec that the public API shows.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  known: bool,
  quarantined: bool,
  observation: Observation,
}

/// The names of the variables and of the parts of `observation` that differ.
fn differing_fields(left: &Observed, right: &Observed) -> BTreeSet<String> {
  let fields = |state: &Observed| match to_value(state).expect("plain data") {
    | Value::Object(mut fields) => {
      if let Some(Value::Object(observation)) = fields.remove("observation") {
        fields.extend(observation);
      }
      fields
    },
    | other => panic!("a state is a record, got {other}"),
  };
  let right = fields(right);
  fields(left).into_iter().filter(|(name, value)| right.get(name) != Some(value)).map(|(name, _)| name).collect()
}

fn local() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "local", "localhost", 2551), 2)
}

fn peer() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "peer", "localhost", 2552), PEER)
}

fn compressed_frame(origin_uid: u64, version: u8, index: u16, payload: &[u8]) -> Vec<u8> {
  id_frame(origin_uid, version, None, HeaderRef::Compressed(index), payload)
}

fn id_frame(
  origin_uid: u64,
  version: u8,
  recipient: Option<HeaderRef>,
  manifest: HeaderRef,
  payload: &[u8],
) -> Vec<u8> {
  let header: EnvelopeHeader = EnvelopeHeader {
    version: FixedHeader::HIGHEST_VERSION,
    actor_ref_table_version: version,
    manifest_table_version: version,
    origin_uid,
    serializer: 99,
    sender: None,
    recipient,
    manifest,
    metadata: None,
  };
  let mut body = Vec::new();
  header.encode(&mut body).expect("an encodable header");
  body.extend_from_slice(payload);
  let size = u32::try_from(body.len()).expect("a short envelope");
  [FrameLength::encode_header(size).as_slice(), &body].concat()
}

struct Receiver {
  association: ArteryAssociation<String, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  /// The connections of the control, ordinary, and large stream.
  inbound: [InboundConnection<String, RecordingSerializer>; 3],
  serializer: RecordingSerializer,
}

const STREAMS: [StreamId; 3] = [StreamId::Control, StreamId::Ordinary, StreamId::Large];

impl Receiver {
  fn new() -> Self {
    let clock = FakeClock::default();
    let sampling = InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone());
    let association = ArteryAssociation::new(
      local(),
      peer().address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      AssociationState::new(),
      Discard,
      FakeTimer::new(clock.clone()),
      clock,
    );
    let serializer = RecordingSerializer::default();
    let inbound = STREAMS.map(|_| InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], serializer.clone()));
    let mut receiver = Self { association, sampling, inbound, serializer };
    for stream in STREAMS {
      let header = TcpMagic::DEFAULT.connection_header(stream);
      assert_eq!(receiver.receive_on(stream, &header), Observation::default());
    }
    receiver
  }

  fn receive(&mut self, bytes: &[u8]) -> Observation {
    self.receive_on(StreamId::Ordinary, bytes)
  }

  fn receive_on(&mut self, stream: StreamId, bytes: &[u8]) -> Observation {
    let connection = STREAMS.iter().position(|&known| known == stream).expect("one of the streams");
    let mut observation = Observation::default();
    let Observation { delivered, dropped, refused, .. } = &mut observation;
    self.inbound[connection]
      .receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { envelope, message } => {
          assert_eq!(envelope.header().origin_uid, PEER, "delivery origin");
          delivered.push(message);
        },
        | InboundEvent::Refused { message, origin, .. } => {
          let reason = match origin {
            | RefusedOrigin::Unknown => "unknown",
            | RefusedOrigin::Quarantined => "quarantined",
          };
          let InboundMessage::User(message) = message else { panic!("a control message was refused: {message:?}") };
          refused.push(Refusal { message, reason: reason.to_owned() });
        },
        | InboundEvent::Dropped(error) => {
          dropped.push(match error {
            | EnvelopeError::UnknownManifest => "manifest".to_owned(),
            | EnvelopeError::UnknownActorRef => "actorRef".to_owned(),
            | EnvelopeError::InvalidUserPayload => "payload".to_owned(),
            | other => panic!("the envelope decodes: {other:?}"),
          });
        },
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("well-formed framing");
    observation.calls = take(&mut *self.serializer.0.borrow_mut());
    observation
  }

  /// Completes a handshake; the first one also puts a table of manifests and one of paths in use.
  fn handshake(&mut self) -> Observation {
    let request = HandshakeMessage::Request(HandshakeReq::new(peer(), local().address().clone()));
    let first = self.association.state().peer_uid().is_none();
    let observation = self.receive(&ControlCodec::encode(&request, PEER).expect("an encodable request"));
    assert_eq!(self.association.state().peer_uid(), Some(PEER));
    if first {
      let compression = self.association.compression_mut().expect("the peer is known");
      let actor_refs = compression.actor_refs_mut().inbound_mut();
      let version = actor_refs.advertise(vec![RECIPIENT.into()]).expect("the first table");
      actor_refs.confirm(version);
      let manifests = compression.manifests_mut().inbound_mut();
      let version = manifests.advertise(vec!["other".into(), "s".into()]).expect("the first table");
      manifests.confirm(version);
    }
    observation
  }
}

/// The control and large streams have no tables, so an id is unknown there even if the admitted peer
/// sends it (`ArteryTcpTransport.scala:398`, `ArteryTransport.scala:977-979`).
#[test]
fn an_id_is_resolved_on_the_ordinary_stream_only() {
  let literal = || HeaderRef::Literal("s".into());
  for stream in STREAMS {
    for (part, recipient, manifest) in
      [("manifest", None, HeaderRef::Compressed(1)), ("actorRef", Some(HeaderRef::Compressed(0)), literal())]
    {
      let mut receiver = Receiver::new();
      receiver.handshake();
      let observation = receiver.receive_on(stream, &id_frame(PEER, 1, recipient, manifest, b"AB"));
      let resolved = stream == StreamId::Ordinary;
      let expected = |yes: bool, value: &str| if yes { vec![value.to_owned()] } else { Vec::new() };
      assert_eq!(observation.delivered, expected(resolved, "AB"), "{part} on {stream:?}");
      assert_eq!(observation.dropped, expected(!resolved, part), "{part} on {stream:?}");
      assert_eq!(observation.calls.len(), usize::from(resolved), "{part} on {stream:?}");
      let observation = receiver.receive_on(stream, &id_frame(PEER, 0, None, literal(), b"AB"));
      assert_eq!(observation.delivered, ["AB"], "a literal manifest on {stream:?}");
    }
  }
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<String>>>,
}

struct DeserializationDriver {
  receiver: Receiver,
  observation: Observation,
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
    let differing = differing_fields(&self.observed, &other.observed);
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

impl ReplayDriver for DeserializationDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    let pick = |name: &str| step.nondet_pick(name).expect("the step picks a value").clone();
    let origin = || match String::deserialize(pick("origin")).expect("an origin").as_str() {
      | "peer" => PEER,
      | "stranger" => STRANGER,
      | other => panic!("unknown origin {other}"),
    };
    let bytes = || Vec::<u8>::deserialize(pick("bytes")).expect("a payload");
    let literal = |uid, serializer, manifest: &str, payload: &[u8]| {
      ControlCodec::frame(serializer, manifest, uid, payload).expect("an encodable frame")
    };
    self.observation = match action {
      | init if init.starts_with("init") => {
        self.receiver = Receiver::new();
        Observation::default()
      },
      | "handshake" => self.receiver.handshake(),
      | "quarantine" => {
        self.receiver.association.quarantine_peer();
        Observation::default()
      },
      | "receiveLiteral" => {
        let manifest = String::deserialize(pick("manifest"))?;
        let frame = literal(origin(), u32::deserialize(pick("serializer"))?, &manifest, &bytes());
        self.receiver.receive(&frame)
      },
      | "receiveCompressed" => {
        let stream = match String::deserialize(pick("stream"))?.as_str() {
          | "control" => StreamId::Control,
          | "ordinary" => StreamId::Ordinary,
          | "large" => StreamId::Large,
          | other => panic!("unknown stream {other}"),
        };
        let (version, index) = (u8::deserialize(pick("version"))?, u16::deserialize(pick("index"))?);
        self.receiver.receive_on(stream, &compressed_frame(origin(), version, index, &bytes()))
      },
      | "receiveTwoInAChunk" => {
        let frames = [literal(origin(), 99, "s", &bytes()), literal(PEER, 99, "s", b"C")];
        self.receiver.receive(&frames.concat())
      },
      | other => panic!("the driver does not know the action `{other}`"),
    };
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let state = self.receiver.association.state();
    let observed = Observed {
      known: state.peer_uid().is_some(),
      quarantined: state.retired().contains(&PEER),
      observation: self.observation.clone(),
    };
    Ok(ComparedState { observed, log: Some(self.log.clone()) })
  }
}

impl State<DeserializationDriver> for ComparedState {
  fn from_driver(driver: &DeserializationDriver) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for DeserializationDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (ReplayResult<()>, Log) {
  let log = Log::default();
  let driver =
    DeserializationDriver { receiver: Receiver::new(), observation: Observation::default(), log: log.clone() };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_inbound_deserialization_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_inbound_deserialization {init}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_inbound_deserialization_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(200),
          max_steps: Some(20),
          seed: "0x1471".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_inbound_deserialization_matches_quint_spec() {
  let (outcome, log) = replay("init");
  if let Err(error) = outcome {
    panic!("`{}` diverges on {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
  }
  let expected = ["handshake", "init", "quarantine", "receiveCompressed", "receiveLiteral", "receiveTwoInAChunk"];
  assert_eq!(*log.actions.borrow(), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at a frame the rule is about. The first
/// list names what must differ there, and the second one what may differ as well.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_inbound_deserialization_rejects_each_mutant() {
  let any_frame = ["receiveCompressed", "receiveLiteral", "receiveTwoInAChunk"].as_slice();
  let literal_frame = ["receiveLiteral", "receiveTwoInAChunk"].as_slice();
  for (mutant, actions, must, may) in [
    ("initChecksBeforeDeserializing", any_frame, [].as_slice(), ["calls", "dropped", "refused"].as_slice()),
    ("initDeliversBeforeHandshake", literal_frame, &["delivered", "refused"], &[]),
    ("initDeliversQuarantined", literal_frame, &["delivered", "refused"], &[]),
    ("initResolvesForAnyOrigin", &["receiveCompressed"], &["calls", "dropped"], &["refused"]),
    ("initResolvesOnEveryStream", &["receiveCompressed"], &["calls", "dropped"], &["delivered"]),
    ("initDeliversTwice", any_frame, &["delivered"], &[]),
    ("initDeliversRejected", any_frame, &["delivered"], &[]),
    ("initStopsAfterDrop", &["receiveTwoInAChunk"], &["calls"], &["delivered", "refused"]),
    ("initIgnoresUnknown", literal_frame, &["refused"], &[]),
    ("initReportsQuarantinedAsUnknown", literal_frame, &["refused"], &[]),
  ] {
    let (outcome, log) = replay(mutant);
    assert!(outcome.is_err(), "`{mutant}` agrees with the implementation");
    let differing = log.differing.borrow();
    assert!(actions.contains(&log.action.borrow().as_str()), "`{mutant}` diverges at {:?}", log.action.borrow());
    assert!(!differing.is_empty(), "`{mutant}` failed without a differing state");
    assert!(must.iter().all(|&field| differing.contains(field)), "`{mutant}` diverges on {differing:?}");
    let named = |field: &String| must.contains(&field.as_str()) || may.contains(&field.as_str());
    assert!(differing.iter().all(named), "`{mutant}` diverges on {differing:?}");
  }
}
