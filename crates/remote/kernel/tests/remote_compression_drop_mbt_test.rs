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

//! When an association drops its compression tables: tests over the wire and the replay of
//! `specs/interface/remote_compression_drop_contract.qnt` (#451).

use std::borrow::Cow;
use std::result::Result as PortResult;
use std::{cell::RefCell, collections::BTreeSet, path::Path, rc::Rc, result, sync::Arc};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::{AssociationCompression, CompressionMessage, CompressionTable, InboundSampling, PeerCompression},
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
  framing::{FrameLength, StreamId, TcpMagic},
  handshake::HandshakePhase,
};
use fraktor_remote_port::RemoteSerializerPort;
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
const RESTARTED_PEER: u64 = 20;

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

  fn send_compression(&mut self, _: &CompressionMessage) {}
}

fn address(system: &str, port: u16) -> Address {
  Address::with_host_port("pekko", system, "localhost", port)
}

/// The manifest at index 0 of every table that `owner` shares.
fn manifest_of(owner: u64) -> String {
  format!("manifest-{owner}")
}

fn table(owner: u64, version: TableVersion) -> CompressionTable<Arc<str>> {
  CompressionTable::new(LOCAL_UID, version, vec![(manifest_of(owner).into(), 0)])
}

/// The local system with one association, whose peer restarts on the same address with another UID.
struct System {
  association: ArteryAssociation<String, Discard, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  control: InboundConnection<String, ManifestEcho>,
  ordinary: InboundConnection<String, ManifestEcho>,
}

impl System {
  fn new() -> Self {
    let connection = |stream| {
      let mut connection = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], ManifestEcho);
      let mut association = Self::association();
      connection
        .receive(
          &TcpMagic::DEFAULT.connection_header(stream),
          &mut association,
          &mut Self::sampling(),
          OwnControlLane,
          |event| match event {
            | InboundEvent::Delivered { .. } => panic!("a connection header holds no message"),
            | InboundEvent::Refused { .. } => panic!("no user message to refuse"),
            | InboundEvent::Dropped(error) => panic!("a connection header holds no envelope: {error:?}"),
            | InboundEvent::System { .. } => panic!("no system message was sent"),
            | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
          },
        )
        .expect("a valid connection header");
      connection
    };
    Self {
      association: Self::association(),
      sampling: Self::sampling(),
      control: connection(StreamId::Control),
      ordinary: connection(StreamId::Ordinary),
    }
  }

  fn sampling() -> InboundSampling<FakeTimer, FakeClock> {
    let clock = FakeClock::default();
    InboundSampling::new(FakeTimer::new(clock.clone()), clock)
  }

  fn association() -> ArteryAssociation<String, Discard, FakeTimer, FakeClock> {
    let clock = FakeClock::default();
    ArteryAssociation::new(
      UniqueAddress::new(address("local", 2551), LOCAL_UID),
      address("peer", 2552),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      AssociationState::new(),
      Discard,
      FakeTimer::new(clock.clone()),
      clock,
    )
  }

  fn handshake(&mut self, uid: u64) {
    let from = UniqueAddress::new(address("peer", 2552), uid);
    let request = HandshakeMessage::Request(HandshakeReq::new(from, address("local", 2551)));
    let frame = ControlCodec::encode(&request, uid).expect("an encodable request");
    self
      .control
      .receive(&frame, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => panic!("a handshake is not a user message"),
        | InboundEvent::Refused { .. } => panic!("no user message to refuse"),
        | InboundEvent::Dropped(error) => panic!("the request decodes: {error:?}"),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("well-formed framing");
    assert_eq!(self.association.state().peer_uid(), Some(uid));
  }

  /// Receives a user frame whose manifest is index 0 of table `version`.
  fn receive_compressed(&mut self, uid: u64, version: u8) -> Received {
    let header: EnvelopeHeader = EnvelopeHeader {
      version: FixedHeader::HIGHEST_VERSION,
      actor_ref_table_version: 0,
      manifest_table_version: version,
      origin_uid: uid,
      serializer: 99,
      sender: None,
      recipient: None,
      manifest: HeaderRef::Compressed(0),
      metadata: None,
    };
    let mut envelope = Vec::new();
    header.encode(&mut envelope).expect("an encodable header");
    let length = u32::try_from(envelope.len()).expect("a short envelope");
    let frame = [FrameLength::encode_header(length).as_slice(), &envelope].concat();
    let received = RefCell::new(None);
    self
      .ordinary
      .receive(&frame, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message, .. } => *received.borrow_mut() = Some(Received::Delivered(message)),
        | InboundEvent::Refused { .. } => *received.borrow_mut() = Some(Received::Refused),
        | InboundEvent::Dropped(error) => *received.borrow_mut() = Some(Received::Dropped(error)),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("well-formed framing");
    received.into_inner().expect("a user message has an outcome")
  }

  fn manifests(&mut self) -> &mut PeerCompression<Arc<str>> {
    self.association.compression_mut().expect("the peer is known").manifests_mut()
  }

  fn advertise(&mut self) {
    let peer = self.association.state().peer_uid().expect("the peer is known");
    self
      .manifests()
      .inbound_mut()
      .advertise(vec![manifest_of(peer).into()])
      .expect("no other advertisement is in progress");
  }

  /// `from` acknowledges the version after the one in use.
  fn acknowledge(&mut self, from: u64) {
    let version = self.manifests().inbound().versions().next_version();
    self.manifests().on_advertisement_ack(from, version);
  }

  /// `from` advertises the version after the one in use.
  fn offer_table(&mut self, from: u64) -> bool {
    let version = self.manifests().outbound().table().version().next();
    self.manifests().on_advertisement(from, table(from, version), LOCAL_UID)
  }

  /// A known peer, tables in use in both directions, and the next ones in flight.
  fn with_tables() -> Self {
    let mut system = Self::new();
    system.handshake(PEER);
    system.advertise();
    system.acknowledge(PEER);
    system.advertise();
    assert!(system.offer_table(PEER));
    assert_eq!(system.manifests().outbound_mut().finish_install(), TableVersion::new(1));
    assert!(system.offer_table(PEER));
    assert_eq!(system.receive_compressed(PEER, 1), Received::Delivered(manifest_of(PEER)));
    system
  }

  fn compression(&self) -> &AssociationCompression {
    self.association.compression().expect("the peer is known")
  }

  fn assert_empty_tables(&self, peer: u64) {
    let compression = self.compression();
    assert_eq!(compression.manifests(), &PeerCompression::new(peer));
    assert_eq!(compression.actor_refs(), &PeerCompression::new(peer));
  }

  fn assert_quarantined(&self) {
    assert!(self.association.state().retired().contains(&PEER), "the quarantine is recorded");
    self.assert_empty_tables(PEER);
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Received {
  Delivered(String),
  Dropped(EnvelopeError),
  Refused,
}

#[test]
fn no_tables_exist_before_the_handshake() {
  assert!(System::new().association.compression().is_none());
}

#[test]
fn a_restarted_peer_starts_from_empty_tables() {
  let mut system = System::with_tables();
  let refs = system.association.compression_mut().expect("the peer is known").actor_refs_mut();
  assert!(refs.inbound_mut().advertise(Vec::new()).is_some());

  system.handshake(RESTARTED_PEER);

  system.assert_empty_tables(RESTARTED_PEER);
  assert_eq!(system.receive_compressed(RESTARTED_PEER, 1), Received::Dropped(EnvelopeError::UnknownManifest));
  system.advertise();
  assert_eq!(
    system.receive_compressed(RESTARTED_PEER, 1),
    Received::Delivered(manifest_of(RESTARTED_PEER)),
    "version 1 now names the table of the restarted peer"
  );
}

#[test]
fn messages_in_flight_from_the_earlier_incarnation_change_nothing() {
  let mut system = System::with_tables();
  system.handshake(RESTARTED_PEER);
  assert_eq!(system.manifests().outbound_mut().finish_install(), None, "the install was dropped");
  system.advertise();

  system.acknowledge(PEER);
  assert!(!system.offer_table(PEER));
  assert_eq!(system.receive_compressed(PEER, 1), Received::Dropped(EnvelopeError::UnknownManifest));

  let inbound = system.manifests().inbound();
  assert!(inbound.versions().is_advertising());
  assert_eq!(inbound.versions().active(), TableVersion::FIRST);
  assert_eq!(system.manifests().outbound().installing(), None);
}

#[test]
fn a_repeated_handshake_keeps_the_tables() {
  let mut system = System::with_tables();
  let tables = |system: &System| {
    let compression = system.association.compression().expect("a peer");
    (compression.actor_refs().clone(), compression.manifests().clone())
  };
  let before = tables(&system);
  system.handshake(PEER);
  assert_eq!(tables(&system), before);
}

#[test]
fn quarantine_drops_the_tables_and_a_handshake_of_the_same_uid_does_not_restore_them() {
  let mut system = System::with_tables();
  system.association.quarantine_peer();
  system.assert_empty_tables(PEER);
  system.handshake(PEER);
  system.assert_empty_tables(PEER);
}

#[test]
fn a_quarantine_is_recorded_in_every_state_of_the_lane() {
  let mut stopped = System::with_tables();
  stopped.association.cancel();
  stopped.association.quarantine_peer();
  stopped.assert_quarantined();
  assert_eq!(stopped.association.phase(), HandshakePhase::Stopped, "a stopped lane is not started");

  let mut completing = System::with_tables();
  let request = HandshakeReq::new(UniqueAddress::new(address("peer", 2552), PEER), address("local", 2551));
  assert!(completing.association.receive_handshake(HandshakeMessage::Request(request), true));
  assert!(completing.association.complete_handshake().is_some(), "a request is answered");
  assert!(completing.association.in_callback());
  completing.association.quarantine_peer();
  completing.assert_quarantined();
  completing.association.finish_callback();
  completing.assert_quarantined();
}

#[test]
fn a_restarted_lane_drops_only_the_outbound_tables() {
  let mut system = System::with_tables();
  let inbound = system.manifests().inbound().clone();
  system.association.cancel();
  system.association.restart_lane();
  assert_eq!(system.manifests().inbound(), &inbound);
  assert_eq!(system.manifests().outbound(), PeerCompression::new(PEER).outbound());
}

/// Fields of the spec's state that the public API shows.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  peer: u64,
  quarantined: bool,
  inbound_owner: u64,
  inbound_version: u8,
  advertising: bool,
  outbound_owner: u64,
  outbound_version: u8,
  installing: bool,
  outcome: String,
}

fn owner_of(manifest: Option<&str>) -> u64 {
  manifest.map_or(0, |manifest| manifest.trim_start_matches("manifest-").parse().expect("a manifest names its owner"))
}

impl Observed {
  fn of(system: &System, outcome: &str) -> Self {
    let state = system.association.state();
    let peer = state.peer_uid();
    let empty = PeerCompression::new(0);
    let tables = system.association.compression().map_or(&empty, AssociationCompression::manifests);
    let (inbound, outbound) = (tables.inbound(), tables.outbound());
    Self {
      peer: peer.unwrap_or(0),
      quarantined: peer.is_some_and(|uid| state.retired().contains(&uid)),
      inbound_owner: owner_of(inbound.active().entries().first().map(AsRef::as_ref)),
      inbound_version: inbound.versions().active().value(),
      advertising: inbound.versions().is_advertising(),
      outbound_owner: owner_of(outbound.table().dictionary().first().map(|(manifest, _)| manifest.as_ref())),
      outbound_version: outbound.table().version().value(),
      installing: outbound.installing().is_some(),
      outcome: outcome.to_owned(),
    }
  }

  fn differing_fields(&self, other: &Self) -> BTreeSet<String> {
    let fields = |state: &Self| match to_value(state).expect("plain data") {
      | Value::Object(fields) => fields,
      | other => panic!("a state is a record, got {other}"),
    };
    let other = fields(other);
    fields(self).into_iter().filter(|(name, value)| other.get(name) != Some(value)).map(|(name, _)| name).collect()
  }
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Debug, Default)]
struct Log {
  actions: Rc<RefCell<BTreeSet<String>>>,
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<String>>>,
}

struct DropDriver {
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
    let differing = self.observed.differing_fields(&other.observed);
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

fn pick(step: &dyn StepView, name: &str) -> u64 {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step picks no `{name}`"));
  u64::deserialize(value.clone()).expect("a UID or a version")
}

impl ReplayDriver for DropDriver {
  type State = ComparedState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.log.actions.borrow_mut().insert(action.to_owned());
    action.clone_into(&mut self.log.action.borrow_mut());
    self.outcome = "none";
    match action {
      | init if init.starts_with("init") => self.system = System::new(),
      | "receiveHandshake" => self.system.handshake(pick(step, "handshakeUid")),
      | "quarantinePeer" => self.system.association.quarantine_peer(),
      | "quarantineStoppedLane" => {
        self.system.association.cancel();
        self.system.association.quarantine_peer();
        self.system.association.restart_lane();
      },
      | "restartLane" => {
        self.system.association.cancel();
        self.system.association.restart_lane();
      },
      | "advertise" => self.system.advertise(),
      | "receiveAck" => self.system.acknowledge(pick(step, "ackUid")),
      | "receiveTable" => {
        self.system.offer_table(pick(step, "tableUid"));
      },
      | "finishInstall" => {
        self.system.manifests().outbound_mut().finish_install();
      },
      | "receiveFrame" => {
        let version = u8::try_from(pick(step, "frameVersion"))?;
        self.outcome = match self.system.receive_compressed(pick(step, "frameUid"), version) {
          | Received::Delivered(manifest) => {
            assert_eq!(owner_of(Some(&manifest)), pick(step, "frameUid"), "a manifest of the sender's own table");
            "delivered"
          },
          | Received::Dropped(EnvelopeError::UnknownManifest) => "unknownManifest",
          | Received::Dropped(error) => panic!("the frame decodes: {error:?}"),
          | Received::Refused => "refused",
        };
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(ComparedState { observed: Observed::of(&self.system, self.outcome), log: Some(self.log.clone()) })
  }
}

impl State<DropDriver> for ComparedState {
  fn from_driver(driver: &DropDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for DropDriver {
  type State = ComparedState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = DropDriver { system: System::new(), outcome: "none", log: log.clone() };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_compression_drop_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_compression_drop {init}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_compression_drop_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(200),
          max_steps: Some(20),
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
fn remote_compression_drop_matches_quint_spec() {
  let (outcome, log) = replay("init");
  if let Err(error) = outcome {
    panic!("`{}` diverges on {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
  }
  let expected = [
    "advertise",
    "finishInstall",
    "init",
    "quarantinePeer",
    "quarantineStoppedLane",
    "receiveAck",
    "receiveFrame",
    "receiveHandshake",
    "receiveTable",
    "restartLane",
  ];
  assert_eq!(*log.actions.borrow(), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at an action the rule is about, and only
/// on fields it governs. The first diverging walk decides which of them it is, and the order of the
/// walks is the one in which the file system lists their files.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_compression_drop_rejects_each_mutant() {
  let inbound = ["advertising", "inboundOwner", "inboundVersion"];
  let outbound = ["outboundOwner", "outboundVersion"];
  let install = ["installing"];
  let quarantines = ["quarantinePeer", "quarantineStoppedLane"];
  for (mutant, actions, governed) in [
    ("initKeepsInboundOnNewPeer", &["receiveHandshake"][..], inbound.to_vec()),
    ("initKeepsOutboundOnNewPeer", &["receiveHandshake"], outbound.to_vec()),
    ("initKeepsInstallOnNewPeer", &["receiveHandshake"], install.to_vec()),
    ("initKeepsTablesOnQuarantine", &quarantines, [&inbound[..], &outbound, &install].concat()),
    ("initIgnoresQuarantineOfStoppedLane", &["quarantineStoppedLane"], [&["quarantined"][..], &inbound].concat()),
    ("initKeepsOutboundOnLaneRestart", &["restartLane"], [&outbound[..], &install].concat()),
    ("initTakesAckOfEarlierPeer", &["receiveAck"], inbound.to_vec()),
  ] {
    let (outcome, log) = replay(mutant);
    assert!(outcome.is_err(), "`{mutant}` agrees with the implementation");
    let (action, differing) = (log.action.borrow(), log.differing.borrow());
    assert!(actions.contains(&action.as_str()), "`{mutant}` diverges in `{action}` on {differing:?}");
    assert!(!differing.is_empty(), "`{mutant}` failed without a differing state");
    assert!(differing.iter().all(|field| governed.contains(&field.as_str())), "`{mutant}` diverges on {differing:?}");
  }
}
