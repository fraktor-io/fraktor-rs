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

//! 1:1 Quint MBT runtime replay and negative controls for `remote_association.qnt` (#442)
//! driving the real `AssociationRegistry`.

extern crate fraktor_remote_testkit;

use std::collections::BTreeMap;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, DuplicateHandshakeStage, RoutedHandshakeItem},
  control::{HandshakeReq, UniqueAddress},
  handshake::HandshakeTransportSettings,
};
use fraktor_remote_kernel_domain::{
  association_state::{InboundDeliveryDecision, IncarnationTransition, UidQuarantineStatus, UidRegistrationDecision},
  framing::StreamId,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct BigInt {
  #[serde(rename = "#bigint")]
  raw: String,
}

impl BigInt {
  fn as_u64(&self) -> u64 {
    self.raw.parse().expect("valid non-negative Quint #bigint")
  }

  fn as_u32(&self) -> u32 {
    self.raw.parse().expect("valid u32 Quint #bigint")
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceState {
  action: String,
  inc1: BigInt,
  inc2: BigInt,
  peer1: BigInt,
  peer2: BigInt,
  last_op: String,
  last_assoc: BigInt,
  last_uid: BigInt,
  last_reg: String,
  last_trans: String,
  last_delivery: String,
  last_sent_quarantined: bool,
  uid_state1: String,
  uid_state2: String,
  last_status: String,
  last_is_quarantined: bool,
  last_is_harmless: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  inc: [u32; 2],
  peer: [u64; 2],
  last_reg: String,
  last_trans: String,
  last_delivery: String,
  last_sent_quarantined: bool,
  uid_state: [String; 2],
  last_status: String,
  last_is_quarantined: bool,
  last_is_harmless: bool,
}

impl Snapshot {
  fn first_difference(&self, expected: &Self) -> Option<&'static str> {
    [
      ("inc", self.inc == expected.inc),
      ("peer", self.peer == expected.peer),
      ("last_reg", self.last_reg == expected.last_reg),
      ("last_trans", self.last_trans == expected.last_trans),
      ("last_delivery", self.last_delivery == expected.last_delivery),
      ("last_sent_quarantined", self.last_sent_quarantined == expected.last_sent_quarantined),
      ("uid_state", self.uid_state == expected.uid_state),
      ("last_status", self.last_status == expected.last_status),
      ("last_is_quarantined", self.last_is_quarantined == expected.last_is_quarantined),
      ("last_is_harmless", self.last_is_harmless == expected.last_is_harmless),
    ]
    .into_iter()
    .find_map(|(field, equal)| (!equal).then_some(field))
  }
}

/// The first step where the runtime left the Quint trace, and the first field that differed.
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  detail: String,
}

struct RuntimeHarness {
  registry: AssociationRegistry<()>,
  last_reg: &'static str,
  last_trans: &'static str,
  last_delivery: &'static str,
  last_sent_quarantined: bool,
  last_target: (u32, u64),
}

impl RuntimeHarness {
  fn new() -> Self {
    let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2550), 100);
    let settings = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
    let mut registry = AssociationRegistry::new(local, settings);
    let assoc1 = registry.ensure_association(Address::with_host_port("pekko", "peer1", "127.0.0.1", 2551), 0);
    let assoc2 = registry.ensure_association(Address::with_host_port("pekko", "peer2", "127.0.0.1", 2552), 0);
    assert_eq!((assoc1, assoc2), (1, 2));
    Self {
      registry,
      last_reg: "none",
      last_trans: "none",
      last_delivery: "none",
      last_sent_quarantined: false,
      last_target: (0, 0),
    }
  }

  fn snapshot(&self) -> Snapshot {
    let a1 = self.registry.association(1).expect("association 1 exists");
    let a2 = self.registry.association(2).expect("association 2 exists");
    let status = self.last_status();
    Snapshot {
      inc: [a1.incarnation(), a2.incarnation()],
      peer: [a1.peer_uid().unwrap_or(0), a2.peer_uid().unwrap_or(0)],
      last_reg: self.last_reg.to_owned(),
      last_trans: self.last_trans.to_owned(),
      last_delivery: self.last_delivery.to_owned(),
      last_sent_quarantined: self.last_sent_quarantined,
      uid_state: [format!("{:?}", a1.uid_state()), format!("{:?}", a2.uid_state())],
      last_status: format!("{status:?}"),
      last_is_quarantined: status.is_quarantined(),
      last_is_harmless: status.is_harmless(),
    }
  }

  /// The quarantine status of the step's UID on its association; a missing
  /// association quarantines nothing.
  fn last_status(&self) -> UidQuarantineStatus {
    let (assoc, uid) = self.last_target;
    self.registry.association(assoc).map_or(UidQuarantineStatus::NotQuarantined, |a| a.quarantine_status(uid))
  }

  fn apply(&mut self, state: &TraceState) {
    let (assoc, uid) = (state.last_assoc.as_u32(), state.last_uid.as_u64());
    self.last_target = (assoc, uid);
    match state.last_op.as_str() {
      | "init" => *self = Self::new(),
      | "complete_handshake" => self.apply_complete_handshake(assoc, uid),
      | "quarantine" => self.apply_quarantine(assoc, uid, false),
      | "quarantine_harmless" => self.apply_quarantine(assoc, uid, true),
      | "inbound_message" => self.apply_inbound_message(assoc, uid),
      | other => panic!("unexpected Quint operation: {other}"),
    }
  }

  fn apply_complete_handshake(&mut self, assoc: u32, uid: u64) {
    let (completion, _) = self.registry.complete_handshake_by_id(assoc, uid, 0);
    self.last_reg = match completion.registration() {
      | UidRegistrationDecision::Registered => "registered",
      | UidRegistrationDecision::AlreadyOwned => "already_owned",
      | UidRegistrationDecision::Collision { .. } => "collision",
      | UidRegistrationDecision::RejectedSelfAddress => "rejected_self",
    };
    self.last_trans = match completion.transition() {
      | None => "none",
      | Some(IncarnationTransition::InitialRegistration) => "initial",
      | Some(IncarnationTransition::Unchanged) => "unchanged",
      | Some(IncarnationTransition::NewIncarnation { .. }) => "new_incarnation",
    };
    self.last_sent_quarantined = completion.sends_quarantined();
    self.last_delivery = "none";
  }

  fn apply_quarantine(&mut self, assoc: u32, uid: u64, harmless: bool) {
    self.registry.quarantine_uid(assoc, uid, harmless);
    (self.last_reg, self.last_trans, self.last_delivery, self.last_sent_quarantined) = ("none", "none", "none", false);
  }

  fn apply_inbound_message(&mut self, assoc: u32, origin_uid: u64) {
    let decision = self.registry.evaluate_inbound(assoc, origin_uid);
    (self.last_reg, self.last_trans, self.last_sent_quarantined) = ("none", "none", false);
    self.last_delivery = match decision {
      | InboundDeliveryDecision::Deliver => "deliver",
      | InboundDeliveryDecision::DropUnknownOrigin => "drop_unknown",
      | InboundDeliveryDecision::DropUidOwnerMismatch => "drop_mismatch",
      | InboundDeliveryDecision::DropQuarantined => "drop_quarantined",
      | InboundDeliveryDecision::DropHarmlessQuarantined => "drop_harmless",
    };
  }
}

fn replay_run(steps: &[TraceState]) -> Result<(), Divergence> {
  let mut harness = RuntimeHarness::new();
  for (idx, step) in steps.iter().enumerate() {
    harness.apply(step);
    let actual = harness.snapshot();
    let expected = Snapshot {
      inc: [step.inc1.as_u32(), step.inc2.as_u32()],
      peer: [step.peer1.as_u64(), step.peer2.as_u64()],
      last_reg: step.last_reg.clone(),
      last_trans: step.last_trans.clone(),
      last_delivery: step.last_delivery.clone(),
      last_sent_quarantined: step.last_sent_quarantined,
      uid_state: [step.uid_state1.clone(), step.uid_state2.clone()],
      last_status: step.last_status.clone(),
      last_is_quarantined: step.last_is_quarantined,
      last_is_harmless: step.last_is_harmless,
    };
    if let Some(field) = actual.first_difference(&expected) {
      let detail = format!("actual={actual:?}, expected={expected:?}");
      return Err(Divergence { step: idx, action: step.action.clone(), field, detail });
    }
  }
  Ok(())
}

#[test]
fn remote_association_runs_replay() {
  let traces: BTreeMap<String, Vec<TraceState>> =
    serde_json::from_str(include_str!("remote_association_traces.json")).expect("valid positive trace fixture");
  assert_eq!(traces.len(), 5, "all 5 Quint positive runs must be replayed");
  for (name, steps) in &traces {
    if let Err(Divergence { step, action, field, detail }) = replay_run(steps) {
      panic!("positive run {name} step {step} ({action}) diverged at {field}: {detail}");
    }
  }
}

#[test]
fn remote_association_rejects_mutants() {
  let mutants = [
    (include_str!("remote_association_reject_local_uid_traces.json"), (1, "completeHandshake(1, LOCAL_UID)", "peer")),
    (
      include_str!("remote_association_collision_overwrites_owner_traces.json"),
      (2, "completeHandshake(2, 10)", "peer"),
    ),
    (
      include_str!("remote_association_deliver_quarantined_uid_traces.json"),
      (5, "inboundMessage(1, 10)", "last_delivery"),
    ),
    // The broken classification calls the quarantined peer UID known.
    (
      include_str!("remote_association_quarantined_peer_known_traces.json"),
      (4, "completeHandshake(1, 10)", "uid_state"),
    ),
    // The broken classification reports a harmless quarantine as a plain one.
    (
      include_str!("remote_association_harmless_is_plain_traces.json"),
      (3, "quarantineUid(1, 10, true)", "last_status"),
    ),
    // The broken `is_quarantined` misses a harmless quarantine.
    (
      include_str!("remote_association_harmless_not_quarantined_traces.json"),
      (3, "quarantineUid(1, 10, true)", "last_is_quarantined"),
    ),
    // The broken `is_harmless` calls a plain quarantine harmless.
    (
      include_str!("remote_association_plain_is_harmless_traces.json"),
      (3, "quarantineUid(1, 10, false)", "last_is_harmless"),
    ),
  ];
  for (raw_json, (step, action, field)) in mutants {
    let traces: BTreeMap<String, Vec<TraceState>> = serde_json::from_str(raw_json).expect("valid mutant trace fixture");
    assert_eq!(traces.len(), 1, "each mutant fixture holds one run");
    for (run_name, steps) in &traces {
      let divergence = replay_run(steps).map_err(|d| (d.step, d.action, d.field));
      assert_eq!(
        divergence,
        Err((step, action.to_owned(), field)),
        "mutant run {run_name} must diverge at its mutated action"
      );
    }
  }
}

#[test]
fn missing_association_does_not_claim_uid_ownership() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut registry: AssociationRegistry<&'static str> =
    AssociationRegistry::new(local, HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
  let assoc_id = registry.ensure_association(Address::with_host_port("pekko", "sysA", "hostA", 1001), 0);
  let (missing, _) = registry.complete_handshake_by_id(999, 42, 1);
  assert!(missing.transition().is_none());
  assert!(registry.association_by_uid(42).is_none());
  let (real, _) = registry.complete_handshake_by_id(assoc_id, 42, 2);
  assert!(real.registration().permits_completion() && real.transition().is_some());
  assert_eq!(registry.association_by_uid(42).map(|a| a.id()), Some(assoc_id));
}

#[test]
fn preserves_arrival_lane_on_passthrough() {
  let addr_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let addr_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut registry =
    AssociationRegistry::new(addr_b.clone(), HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
  let assoc_id = registry.ensure_association(addr_a.address().clone(), 0);
  let stage = DuplicateHandshakeStage::new(3);
  let req = HandshakeReq::new(addr_a.clone(), addr_b.address().clone());
  assert_eq!(
    stage.route(&registry, assoc_id, 2, RoutedHandshakeItem::User("u")),
    vec![(RoutedHandshakeItem::User("u"), 2)]
  );
  let (done, _) = registry.complete_handshake_by_id(assoc_id, addr_a.uid(), 1);
  assert!(done.registration().permits_completion());
  assert_eq!(
    stage.route(&registry, assoc_id, 2, RoutedHandshakeItem::HandshakeReq(req.clone())),
    vec![(RoutedHandshakeItem::HandshakeReq(req), 2)]
  );
  assert_eq!(
    stage.route(&registry, assoc_id, 1, RoutedHandshakeItem::User("v")),
    vec![(RoutedHandshakeItem::User("v"), 1)]
  );
}
