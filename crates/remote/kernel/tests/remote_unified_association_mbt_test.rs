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

//! Real-path `quint-connect` MBT replay + specific-divergence negative controls for
//! `remote_unified_association_contract.qnt` (#2801), driving the real `AssociationRegistry`,
//! unified `RemoteAssociation`, `LargeMessageRouter`, and `TcpFramingDecoder`.

extern crate fraktor_remote_testkit;

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fmt, fs,
  path::{Path, PathBuf},
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  association::{AssociationRegistry, HandshakeInboundOutcome, RoutedSend, RoutedSendOutcome},
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  control_junction::OutboundControlAction,
  framing::TcpFramingDecoder,
  handshake::{HandshakeSettings, HandshakeTransportSettings},
  large_message::LargeMessageRouter,
  queue_distribution::SelectionPathElement,
  system_message::delivery::SendRefusal,
};
use fraktor_remote_kernel_domain::{
  association_state::{OutboundMessageKind, UidRegistrationDecision},
  framing::StreamId,
};
use fraktor_remote_port::{FrameDecoderPort, FrameSinkPort};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as Replay, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

const SPEC: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/specs/interface/remote_unified_association_contract.qnt");
const SEED: &str = "0x2801";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UnifiedObservation {
  inc1: i64,
  inc2: i64,
  peer1: i64,
  peer2: i64,
  quarantined1: bool,
  quarantined_uid_count: i64,
  quarantined_notices: i64,
  control_queued: i64,
  large_queued: i64,
  ordinary_queued: i64,
  dropped_quarantined: i64,
  hinted_queues: i64,
  control_hints: i64,
  framed_delivered: i64,
}

#[derive(Default)]
struct Progress {
  steps: Cell<usize>,
  action: RefCell<String>,
  divergence: RefCell<Option<String>>,
}

impl fmt::Debug for Progress {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "step {} {}", self.steps.get(), self.action.borrow())
  }
}

struct Observed<D> {
  driver: D,
  progress: Rc<Progress>,
}

#[derive(Debug)]
struct ObservedState<S> {
  state: S,
  progress: Option<Rc<Progress>>,
}

impl<'de, S: Deserialize<'de>> Deserialize<'de> for ObservedState<S> {
  fn deserialize<De: Deserializer<'de>>(deserializer: De) -> Result<Self, De::Error> {
    S::deserialize(deserializer).map(|state| Self { state, progress: None })
  }
}

fn first_field_difference(model: &Value, actual: &Value) -> Option<String> {
  for (field, want) in model.as_object().expect("object state") {
    let got = actual.get(field);
    if got != Some(want) {
      let got_str = got.map_or_else(|| String::from("missing"), Value::to_string);
      return Some(format!("{field}: expected {want}, got {got_str}"));
    }
  }
  None
}

impl<S: Serialize> PartialEq for ObservedState<S> {
  fn eq(&self, implementation: &Self) -> bool {
    let progress = implementation.progress.as_ref().expect("implementation state on RHS");
    let model = serde_json::to_value(&self.state).expect("model state");
    let actual = serde_json::to_value(&implementation.state).expect("implementation state");
    let Some(diff) = first_field_difference(&model, &actual) else {
      return true;
    };
    let step = progress.steps.get().saturating_sub(1);
    *progress.divergence.borrow_mut() = Some(format!("step {step} {}.{diff}", progress.action.borrow()));
    false
  }
}

impl State<Observed<UnifiedDriver>> for ObservedState<UnifiedObservation> {
  fn from_driver(observed: &Observed<UnifiedDriver>) -> QuintResult<Self> {
    Ok(Self { state: observed.driver.observe_state()?, progress: Some(Rc::clone(&observed.progress)) })
  }
}

impl Driver for Observed<UnifiedDriver> {
  type State = ObservedState<UnifiedObservation>;

  fn config() -> Config {
    <UnifiedDriver as Driver>::config()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    let action = step.action_taken().to_owned();
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(action);
    Driver::step(&mut self.driver, step)
  }
}

impl ReplayDriver for Observed<UnifiedDriver> {
  type State = ObservedState<UnifiedObservation>;

  fn config() -> ReplayConfig {
    <UnifiedDriver as ReplayDriver>::config()
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken().to_owned();
    self.progress.steps.set(self.progress.steps.get() + 1);
    self.progress.action.replace(action);
    ReplayDriver::step(&mut self.driver, step)
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(ObservedState { state: self.driver.observe_state()?, progress: Some(Rc::clone(&self.progress)) })
  }
}

#[derive(Default)]
struct CountingSink(usize);

impl FrameSinkPort for CountingSink {
  fn on_frame(&mut self, _stream_id: u8, _frame: &[u8]) {
    self.0 += 1;
  }
}

struct UnifiedDriver {
  local: UniqueAddress,
  peer1_addr: Address,
  peer2_addr: Address,
  registry: AssociationRegistry<Vec<u8>>,
  assoc1: u32,
  assoc2: u32,
  quarantined_notices: i64,
  dropped_quarantined: i64,
  framed_delivered: i64,
  hinted_queues: i64,
  tick: u64,
}

impl Default for UnifiedDriver {
  fn default() -> Self {
    let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2550), 100);
    let peer1_addr = Address::with_host_port("pekko", "peer1", "127.0.0.1", 2551);
    let peer2_addr = Address::with_host_port("pekko", "peer2", "127.0.0.1", 2552);
    let settings = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
    let mut registry = AssociationRegistry::new(local.clone(), settings);
    let assoc1 = registry.ensure_association(peer1_addr.clone(), 0);
    let assoc2 = registry.ensure_association(peer2_addr.clone(), 0);
    let router = LargeMessageRouter::new(vec!["/user/large*".into()], 2, 256 * 1024, 2 * 1024 * 1024).expect("router");
    registry.association_mut(assoc1).expect("assoc1").set_router(router);
    Self {
      local,
      peer1_addr,
      peer2_addr,
      registry,
      assoc1,
      assoc2,
      quarantined_notices: 0,
      dropped_quarantined: 0,
      framed_delivered: 0,
      hinted_queues: 0,
      tick: 1,
    }
  }
}

impl ReplayDriver for UnifiedDriver {
  type State = UnifiedObservation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken().to_owned();
    self.tick += 1;
    match action.as_str() {
      | "Init" => {
        *self = Self::default();
      },
      | "HandshakePeer1_10" | "HandshakePeer1_20" => {
        let uid: u64 = if action == "HandshakePeer1_20" { 20 } else { 10 };
        let req = HandshakeReq::new(UniqueAddress::new(self.peer1_addr.clone(), uid), self.local.address().clone());
        let outcome = self.registry.receive_handshake_req(&req, self.tick);
        assert!(matches!(outcome, HandshakeInboundOutcome::AcceptedRequest { .. }), "expected accept: {outcome:?}");
      },
      | "HandshakePeer2Collision" => {
        let peer1_uid = self.registry.association(self.assoc1).and_then(|a| a.peer_uid()).expect("peer1 uid");
        let req =
          HandshakeReq::new(UniqueAddress::new(self.peer2_addr.clone(), peer1_uid), self.local.address().clone());
        match self.registry.receive_handshake_req(&req, self.tick) {
          | HandshakeInboundOutcome::Rejected { completion, quarantined_notice } => {
            assert!(matches!(completion.registration(), UidRegistrationDecision::Collision { .. }));
            if quarantined_notice.is_some() {
              self.quarantined_notices += 1;
            }
          },
          | other => panic!("expected Rejected collision, got {other:?}"),
        }
      },
      | "QuarantinePeer1" => {
        let peer1_uid = self.registry.association(self.assoc1).and_then(|a| a.peer_uid()).expect("peer1 uid");
        self.registry.quarantine_uid(self.assoc1, peer1_uid, false, self.tick);
      },
      | "SendUserOrdinary" => {
        let routed = self
          .registry
          .send_routed(
            self.peer1_addr.clone(),
            RoutedSend {
              kind: OutboundMessageKind::UserMessage,
              path: "/user/ordinary",
              path_uid: 1,
              selection: &[],
              payload_len: 16,
              message: b"ordinary".to_vec(),
            },
            self.tick,
          )
          .expect("ordinary send");
        if matches!(routed, RoutedSendOutcome::Refused { reason: SendRefusal::Quarantined, .. }) {
          self.dropped_quarantined += 1;
        }
      },
      | "SendUserLarge" => {
        let routed = self
          .registry
          .send_routed(
            self.peer1_addr.clone(),
            RoutedSend {
              kind: OutboundMessageKind::UserMessage,
              path: "/user/large1",
              path_uid: 2,
              selection: &[],
              payload_len: 512 * 1024,
              message: b"large".to_vec(),
            },
            self.tick,
          )
          .expect("large send");
        if matches!(routed, RoutedSendOutcome::Refused { reason: SendRefusal::Quarantined, .. }) {
          self.dropped_quarantined += 1;
        }
      },
      | "SendControlPierce" => {
        let routed = self
          .registry
          .send_routed(
            self.peer1_addr.clone(),
            RoutedSend {
              kind: OutboundMessageKind::ControlMessage,
              path: "/system/control",
              path_uid: 0,
              selection: &[],
              payload_len: 8,
              message: b"ctrl".to_vec(),
            },
            self.tick,
          )
          .expect("control send");
        assert!(
          matches!(routed, RoutedSendOutcome::Control { action: OutboundControlAction::Buffered, .. }),
          "control message must pierce quarantine: {routed:?}"
        );
      },
      | "SendActorSelectionPierce" => {
        let routed = self
          .registry
          .send_routed(
            self.peer1_addr.clone(),
            RoutedSend {
              kind: OutboundMessageKind::ActorSelectionOrdinary,
              path: "/user/sel",
              path_uid: 3,
              selection: &[],
              payload_len: 12,
              message: b"sel".to_vec(),
            },
            self.tick,
          )
          .expect("selection send");
        assert!(matches!(routed, RoutedSendOutcome::Queued(_)), "actor selection must pierce quarantine: {routed:?}");
      },
      | "FrameRoundTrip" => {
        let mut decoder = TcpFramingDecoder::from_raw_parts(&[*b"PEKK"], 256 * 1024, 2 * 1024 * 1024);
        let mut sink = CountingSink::default();
        let wire = [b"PEKK\x02".as_slice(), &4i32.to_le_bytes(), b"ping"].concat();
        let delivered = decoder.offer_and_drain(&wire, &mut sink).expect("decode");
        decoder.end_of_input().expect("eof");
        assert_eq!((delivered, sink.0), (1, 1));
        self.framed_delivered += delivered as i64;
      },
      | "SendTerminationHint" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        self.hinted_queues = i64::from(assoc.send_termination_hint(&b"hint".to_vec()));
      },
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let a1 = self.registry.association(self.assoc1).expect("assoc1");
    let a2 = self.registry.association(self.assoc2).expect("assoc2");
    Ok(UnifiedObservation {
      inc1: i64::from(a1.incarnation()),
      inc2: i64::from(a2.incarnation()),
      peer1: i64::try_from(a1.peer_uid().unwrap_or(0)).expect("i64"),
      peer2: i64::try_from(a2.peer_uid().unwrap_or(0)).expect("i64"),
      quarantined1: a1.is_quarantined(),
      quarantined_uid_count: i64::try_from(a1.quarantined_uids().len()).expect("i64"),
      quarantined_notices: self.quarantined_notices,
      control_queued: i64::try_from(a1.pending_control()).expect("i64"),
      large_queued: i64::try_from(a1.router().pending_large()).expect("i64"),
      ordinary_queued: i64::try_from(a1.router().pending_ordinary()).expect("i64"),
      dropped_quarantined: self.dropped_quarantined,
      hinted_queues: self.hinted_queues,
      control_hints: i64::try_from(a1.router().pending_control()).expect("i64"),
      framed_delivered: self.framed_delivered,
    })
  }
}

impl Driver for UnifiedDriver {
  type State = UnifiedObservation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<UnifiedDriver> for UnifiedObservation {
  fn from_driver(driver: &UnifiedDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn write_mutant_spec(name: &str, find: &str, replace: &str) -> (PathBuf, PathBuf) {
  let src = fs::read_to_string(SPEC).expect("read spec");
  assert!(src.contains(find), "mutant {name}: target snippet not found");
  let mutated = src.replacen(find, replace, 1);
  let nanos = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_nanos();
  let dir = temp_dir().join(format!("remote_unified_assoc_{name}_{nanos}"));
  fs::create_dir_all(&dir).expect("create mutant spec dir");
  let path = dir.join("remote_unified_association_contract.qnt");
  fs::write(&path, mutated).expect("write mutant spec");
  (dir, path)
}

fn replay_cached(entry_id: &str, run: &str) -> Result<usize, String> {
  let progress = Rc::new(Progress::default());
  let result = ItfRunner::replay_entry(
    Path::new(env!("CARGO_MANIFEST_DIR")),
    entry_id,
    Observed { driver: UnifiedDriver::default(), progress: Rc::clone(&progress) },
  );
  let divergence = progress.divergence.take();
  match (result, divergence) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(diff)) => Err(format!("{run} {diff}")),
    | (other, _) => panic!("{run}: cached replay stopped without a recorded divergence: {other:?}"),
  }
}

fn replay_run(spec_path: &Path, run: &str) -> Result<usize, String> {
  let progress = Rc::new(Progress::default());
  let config = Replay {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: spec_path.to_str().expect("utf8 path").into(),
      main: None,
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  };
  let result = run_test(Observed { driver: UnifiedDriver::default(), progress: Rc::clone(&progress) }, config);
  let divergence = progress.divergence.take();
  match (result, divergence) {
    | (Ok(()), None) => Ok(progress.steps.get()),
    | (Err(_), Some(diff)) => Err(format!("{run} {diff}")),
    | (other, _) => panic!("{run}: replay stopped without a recorded divergence: {other:?}"),
  }
}

#[test]
fn actor_selection_lane_follows_the_selection_elements_and_not_the_recipient_uid() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2550), 100);
  let peer = Address::with_host_port("pekko", "peer1", "127.0.0.1", 2551);
  let mut registry: AssociationRegistry<Vec<u8>> =
    AssociationRegistry::new(local, HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
  let assoc_id = registry.ensure_association(peer, 0);
  let router = LargeMessageRouter::new(Vec::new(), 4, 256 * 1024, 2 * 1024 * 1024).expect("4-lane router");
  let assoc = registry.association_mut(assoc_id).expect("assoc");
  assoc.set_router(router);

  // Every selection is anchored at the root guardian (UID 0), so the UID must not choose the lane.
  for (name, path_uid, lane) in [("a", 0, 3), ("a", 1, 3), ("b", 0, 0), ("b", 1, 0)] {
    let message = format!("{name}-{path_uid}").into_bytes();
    let routed = assoc
      .send_routed(RoutedSend {
        kind: OutboundMessageKind::ActorSelectionOrdinary,
        path: "/",
        path_uid,
        selection: &[SelectionPathElement::ChildName(name.into())],
        payload_len: 12,
        message: message.clone(),
      })
      .expect("route");
    let RoutedSendOutcome::Queued(decision) = routed else { panic!("actor selection was not queued: {routed:?}") };
    assert_eq!(decision.stream_id(), LargeMessageRouter::<Vec<u8>>::ORDINARY_STREAM_ID);
    assert_eq!(decision.queue_index(), LargeMessageRouter::<Vec<u8>>::ORDINARY_QUEUE_INDEX + lane);
    assert_eq!(assoc.router_mut().poll_ordinary(lane), Some(message));
  }
}

#[test]
fn timed_out_alias_does_not_hide_other_active_endpoint_association() {
  let dual =
    ArterySettings::default().with_accept_protocol_name_strings(&["fraktor", "pekko"]).expect("known protocols");
  let local = UniqueAddress::new(Address::with_host_port("fraktor", "sysA", "127.0.0.1", 2550), 100);
  let hs = HandshakeSettings {
    timeout: Duration::from_secs(5),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(30),
    liveness_probe_interval: None,
  };
  let mut reg: AssociationRegistry<&'static str> = AssociationRegistry::new(local, hs).with_artery_settings(&dual);
  let pekko_peer = Address::with_host_port("pekko", "sysB", "127.0.0.1", 2552);
  let fraktor_peer = Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552);

  // Establish assoc 1 via fraktor://, then create a separate assoc 2 via pekko:// (e.g. if created first and timed out).
  let id1 = reg.ensure_association(fraktor_peer.clone(), 0);
  let rsp = HandshakeRsp::new(UniqueAddress::new(fraktor_peer, 202));
  assert!(matches!(reg.receive_handshake_rsp(&rsp, 1), HandshakeInboundOutcome::AcceptedResponse { .. }));

  // Even if pekko_peer is sent later, it must reuse active assoc 1 rather than splitting the endpoint.
  let dispatch = reg.send(pekko_peer.clone(), "reused", 2);
  assert_eq!(dispatch.association_id(), id1);
  assert_eq!(dispatch.delivered(), &["reused"]);

  // Now test the reverse: pekko_peer starts and times out, then fraktor_peer completes; a subsequent
  // send to pekko_peer must resolve to the active fraktor_peer association (id2), not restart timed-out id1.
  let mut reg2: AssociationRegistry<&'static str> = AssociationRegistry::new(
    UniqueAddress::new(Address::with_host_port("fraktor", "sysA", "127.0.0.1", 2550), 100),
    hs,
  )
  .with_artery_settings(&dual);
  let d1 = reg2.send(pekko_peer.clone(), "will-timeout", 0);
  let _ = reg2.on_tick(Duration::from_secs(6).as_nanos() as u64);
  let id2 = reg2.ensure_association(Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552), 7);
  assert_ne!(d1.association_id(), id2);
  let rsp2 = HandshakeRsp::new(UniqueAddress::new(Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552), 303));
  assert!(matches!(reg2.receive_handshake_rsp(&rsp2, 8), HandshakeInboundOutcome::AcceptedResponse { .. }));
  let d2 = reg2.send(pekko_peer, "after-fallback", 9);
  assert_eq!(d2.association_id(), id2);
  assert_eq!(d2.delivered(), &["after-fallback"]);
}

#[test]
fn system_messages_route_through_system_delivery_and_quarantine_gates_registry_send() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2550), 100);
  let peer = Address::with_host_port("pekko", "peer1", "127.0.0.1", 2551);
  let mut registry: AssociationRegistry<Vec<u8>> =
    AssociationRegistry::new(local.clone(), HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
  let req = HandshakeReq::new(UniqueAddress::new(peer.clone(), 10), local.address().clone());
  assert!(matches!(registry.receive_handshake_req(&req, 1), HandshakeInboundOutcome::AcceptedRequest { .. }));
  let assoc_id = registry.association_by_address(&peer).expect("assoc").id();

  // SystemMessage routes through SystemMessageDelivery (not router queues or outbound_control).
  let RoutedSendOutcome::Queued(sys_dec) = registry
    .send_routed(
      peer.clone(),
      RoutedSend {
        kind: OutboundMessageKind::SystemMessage,
        path: "/system/watch",
        path_uid: 0,
        selection: &[],
        payload_len: 16,
        message: b"watch".to_vec(),
      },
      2,
    )
    .expect("sys send")
  else {
    panic!("system message was not accepted");
  };
  assert_eq!(sys_dec.stream_id(), LargeMessageRouter::<Vec<u8>>::CONTROL_STREAM_ID);
  assert_eq!(registry.association(assoc_id).expect("assoc").pending_system_messages(), 1);
  assert_eq!(registry.association(assoc_id).expect("assoc").pending_control(), 0);

  // Quarantining UID 10 gates both AssociationRegistry::send and SystemMessage sends,
  // while persisting across incarnation 20 and re-gating if UID 10 returns.
  registry.quarantine_uid(assoc_id, 10, false, 2);
  let blocked = registry.send(peer.clone(), b"dropped".to_vec(), 3);
  assert!(blocked.delivered().is_empty() && blocked.handshake_req().is_none());
  assert_eq!(
    registry
      .send_routed(
        peer.clone(),
        RoutedSend {
          kind: OutboundMessageKind::SystemMessage,
          path: "/system/watch",
          path_uid: 0,
          selection: &[],
          payload_len: 16,
          message: b"blocked".to_vec()
        },
        4
      )
      .expect("sys"),
    RoutedSendOutcome::Refused { reason: SendRefusal::Quarantined, message: b"blocked".to_vec() }
  );

  let req20 = HandshakeReq::new(UniqueAddress::new(peer.clone(), 20), local.address().clone());
  assert!(matches!(registry.receive_handshake_req(&req20, 5), HandshakeInboundOutcome::AcceptedRequest { .. }));
  assert!(!registry.association(assoc_id).expect("assoc").is_quarantined());

  let req10_again = HandshakeReq::new(UniqueAddress::new(peer, 10), local.address().clone());
  assert!(matches!(registry.receive_handshake_req(&req10_again, 6), HandshakeInboundOutcome::AcceptedRequest { .. }));
  assert!(registry.association(assoc_id).expect("assoc").is_quarantined());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_unified_association_replays_positive_runs() {
  let mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE");
  let path = Path::new(SPEC);
  for (run, expected_steps) in [
    ("uidCollisionQuarantineAndMultiStreamTest", 11),
    ("newIncarnationClearsQuarantineGateTest", 7),
    ("quarantinedUidPersistsAcrossIncarnationTest", 8),
    ("terminationHintFollowsTheQuarantineTest", 7),
  ] {
    let actual = match mode {
      | ReplayMode::Cache => replay_cached(&format!("remote_unified_association_contract/{run}"), run),
      | ReplayMode::Live => replay_run(path, run),
    };
    assert_eq!(actual, Ok(expected_steps), "{run}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_unified_association_rejects_mutants() {
  let mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE");
  let mutants = [
    (
      "collision_skips_quarantined",
      "s' = { ...s, quarantinedNotices: s.quarantinedNotices + 1 },",
      "s' = { ...s, quarantinedNotices: s.quarantinedNotices },",
      "uidCollisionQuarantineAndMultiStreamTest step 2 HandshakePeer2Collision.quarantinedNotices: expected 0, got 1",
    ),
    (
      "quarantined_allows_user_send",
      "s' = { ...s, droppedQuarantined: s.droppedQuarantined + 1 }",
      "s' = { ...s, ordinaryQueued: s.ordinaryQueued + 1 }",
      "uidCollisionQuarantineAndMultiStreamTest step 6 SendUserOrdinary.droppedQuarantined: expected 0, got 1",
    ),
    (
      "quarantined_blocks_control_pierce",
      "s' = { ...s, controlQueued: s.controlQueued + 1 },",
      "s' = { ...s, droppedQuarantined: s.droppedQuarantined + 1 },",
      "uidCollisionQuarantineAndMultiStreamTest step 7 SendControlPierce.controlQueued: expected 0, got 1",
    ),
    (
      "quarantined_takes_the_hint",
      "    if (s.quarantined1) {\n      s' = { ...s, hintedQueues: 0 }",
      "    if (false) {\n      s' = { ...s, hintedQueues: 0 }",
      "terminationHintFollowsTheQuarantineTest step 4 SendTerminationHint.controlHints: expected 2, got 1",
    ),
  ];
  for (name, find, replace, expected_divergence) in mutants {
    let run = expected_divergence.split(' ').next().expect("the run of the divergence");
    let actual = match mode {
      | ReplayMode::Cache => {
        let src = fs::read_to_string(SPEC).expect("read spec");
        assert!(src.contains(find), "mutant {name}: target snippet not found");
        replay_cached(&format!("remote_unified_association_contract/mutant/{name}"), run)
      },
      | ReplayMode::Live => {
        let (dir, path) = write_mutant_spec(name, find, replace);
        let result = replay_run(&path, run);
        drop(fs::remove_dir_all(&dir));
        result
      },
    };
    assert_eq!(actual, Err(expected_divergence.to_owned()), "mutant {name}");
  }
}
