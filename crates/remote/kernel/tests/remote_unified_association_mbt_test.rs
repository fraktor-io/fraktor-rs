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

use std::{
  fs,
  path::{Path, PathBuf},
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::{HandshakeReq, UniqueAddress},
  flush::flush_on_shutdown::FlushShutdownState,
  framing::TcpFramingDecoder,
  handshake::HandshakeTransportSettings,
  large_message::LargeMessageRouter,
};
use fraktor_remote_kernel_domain::{
  association_state::{OutboundMessageKind, UidRegistrationDecision},
  framing::StreamId,
};
use fraktor_remote_port::{FrameDecoderPort, FrameSinkPort};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{
  runner::{run_test, Config as Replay, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};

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
  quarantined_notices: i64,
  control_queued: i64,
  large_queued: i64,
  ordinary_queued: i64,
  dropped_quarantined: i64,
  flush_state: String,
  framed_delivered: i64,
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
    let action = step
      .nondet_pick("lastAction")
      .and_then(|v| String::deserialize(v.clone()).ok())
      .unwrap_or_else(|| step.action_taken().to_owned());
    self.tick += 1;
    match action.as_str() {
      | "Init" | "init" => {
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
        self.registry.quarantine_uid(self.assoc1, peer1_uid, false);
      },
      | "SendUserOrdinary" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        if assoc
          .send_routed(OutboundMessageKind::UserMessage, "/user/ordinary", 1, 16, b"ordinary".to_vec())
          .expect("ordinary send")
          .is_none()
        {
          self.dropped_quarantined += 1;
        }
      },
      | "SendUserLarge" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        if assoc
          .send_routed(OutboundMessageKind::UserMessage, "/user/large1", 2, 512 * 1024, b"large".to_vec())
          .expect("large send")
          .is_none()
        {
          self.dropped_quarantined += 1;
        }
      },
      | "SendControlPierce" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        let routed = assoc
          .send_routed(OutboundMessageKind::ControlMessage, "/system/control", 0, 8, b"ctrl".to_vec())
          .expect("control send");
        assert!(routed.is_some(), "control message must pierce quarantine");
      },
      | "SendActorSelectionPierce" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        let routed = assoc
          .send_routed(OutboundMessageKind::ActorSelectionOrdinary, "/user/sel", 3, 12, b"sel".to_vec())
          .expect("selection send");
        assert!(routed.is_some(), "actor selection must pierce quarantine");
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
      | "InitiateFlush" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        assert!(assoc.initiate_flush(1));
      },
      | "CompleteFlushAck" => {
        let assoc = self.registry.association_mut(self.assoc1).expect("assoc1");
        assert_eq!(assoc.on_flush_ack(), FlushShutdownState::Completed);
      },
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let a1 = self.registry.association(self.assoc1).expect("assoc1");
    let a2 = self.registry.association(self.assoc2).expect("assoc2");
    let flush_state = match a1.flush_state() {
      | FlushShutdownState::Idle => "idle",
      | FlushShutdownState::Flushing => "flushing",
      | FlushShutdownState::Completed => "completed",
      | FlushShutdownState::TimedOut => "timed_out",
    };
    Ok(UnifiedObservation {
      inc1: i64::from(a1.incarnation()),
      inc2: i64::from(a2.incarnation()),
      peer1: i64::try_from(a1.peer_uid().unwrap_or(0)).expect("i64"),
      peer2: i64::try_from(a2.peer_uid().unwrap_or(0)).expect("i64"),
      quarantined1: a1.is_quarantined(),
      quarantined_notices: self.quarantined_notices,
      control_queued: i64::try_from(a1.router().pending_control()).expect("i64"),
      large_queued: i64::try_from(a1.router().pending_large()).expect("i64"),
      ordinary_queued: i64::try_from(a1.router().pending_ordinary()).expect("i64"),
      dropped_quarantined: self.dropped_quarantined,
      flush_state: flush_state.to_owned(),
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

fn write_mutant_spec(name: &str, find: &str, replace: &str) -> PathBuf {
  let src = fs::read_to_string(SPEC).expect("read spec");
  assert!(src.contains(find), "mutant {name}: target snippet not found");
  let mutated = src.replacen(find, replace, 1);
  let nanos = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_nanos();
  let path = std::env::temp_dir().join(format!("remote_unified_assoc_{name}_{nanos}.qnt"));
  fs::write(&path, mutated).expect("write mutant spec");
  path
}

fn replay_run(spec_path: &Path, run: &str) -> Result<(), String> {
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
  run_test(UnifiedDriver::default(), config).map_err(|err| format!("{err:?}"))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_unified_association_replays_positive_runs() {
  let path = Path::new(SPEC);
  for run in ["uidCollisionQuarantineAndMultiStreamTest", "newIncarnationClearsQuarantineGateTest"] {
    replay_run(path, run).unwrap_or_else(|e| panic!("positive run {run} diverged: {e}"));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_unified_association_rejects_mutants() {
  let mutants = [
    (
      "collision_skips_quarantined",
      "s' = { ...s, quarantinedNotices: s.quarantinedNotices + 1 },",
      "s' = { ...s, quarantinedNotices: s.quarantinedNotices },",
      "quarantined_notices",
    ),
    (
      "quarantined_allows_user_send",
      "s' = { ...s, droppedQuarantined: s.droppedQuarantined + 1 }",
      "s' = { ...s, ordinaryQueued: s.ordinaryQueued + 1 }",
      "dropped_quarantined",
    ),
    (
      "quarantined_blocks_control_pierce",
      "s' = { ...s, controlQueued: s.controlQueued + 1 },",
      "s' = { ...s, droppedQuarantined: s.droppedQuarantined + 1 },",
      "control_queued",
    ),
  ];
  for (name, find, replace, expected_field) in mutants {
    let path = write_mutant_spec(name, find, replace);
    let err = replay_run(&path, "uidCollisionQuarantineAndMultiStreamTest")
      .expect_err(&format!("mutant {name} must diverge from real runtime"));
    drop(fs::remove_file(&path));
    assert!(err.contains(expected_field), "mutant {name} diverged on wrong field (expected `{expected_field}`): {err}");
  }
}
