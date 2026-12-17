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

//! 1:1 Quint MBT replay and negative controls for `remote_association.qnt` (#442).

use std::collections::{BTreeMap, BTreeSet};

use fraktor_remote_kernel_domain::association_state::{
  AssociationIncarnation, InboundDeliveryDecision, IncarnationTransition, UidQuarantineStatus, UidRegistrationDecision,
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
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  inc: [u32; 2],
  peer: [u64; 2],
  last_reg: String,
  last_trans: String,
  last_delivery: String,
  last_sent_quarantined: bool,
}

struct ModelHarness {
  uid_owner: BTreeMap<u64, u32>,
  inc: [AssociationIncarnation; 2],
  quar: [BTreeSet<u64>; 2],
  harmless: [BTreeSet<u64>; 2],
  last_reg: &'static str,
  last_trans: &'static str,
  last_delivery: &'static str,
  last_sent_quarantined: bool,
}

impl ModelHarness {
  fn new() -> Self {
    Self {
      uid_owner: BTreeMap::new(),
      inc: [AssociationIncarnation::new(); 2],
      quar: [BTreeSet::new(), BTreeSet::new()],
      harmless: [BTreeSet::new(), BTreeSet::new()],
      last_reg: "none",
      last_trans: "none",
      last_delivery: "none",
      last_sent_quarantined: false,
    }
  }

  fn snapshot(&self) -> Snapshot {
    Snapshot {
      inc: [self.inc[0].incarnation(), self.inc[1].incarnation()],
      peer: [self.inc[0].peer_uid().unwrap_or(0), self.inc[1].peer_uid().unwrap_or(0)],
      last_reg: self.last_reg.to_owned(),
      last_trans: self.last_trans.to_owned(),
      last_delivery: self.last_delivery.to_owned(),
      last_sent_quarantined: self.last_sent_quarantined,
    }
  }

  fn apply(&mut self, state: &TraceState) {
    let (assoc, uid) = (state.last_assoc.as_u32(), state.last_uid.as_u64());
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
    let decision = UidRegistrationDecision::evaluate(assoc == 0, assoc, self.uid_owner.get(&uid).copied());
    self.last_reg = match decision {
      | UidRegistrationDecision::Registered => "registered",
      | UidRegistrationDecision::AlreadyOwned => "already_owned",
      | UidRegistrationDecision::Collision { .. } => "collision",
      | UidRegistrationDecision::RejectedSelfAddress => "rejected_self",
    };
    self.last_sent_quarantined = decision.sends_quarantined();
    self.last_delivery = "none";
    if matches!(decision, UidRegistrationDecision::Registered) {
      self.uid_owner.insert(uid, assoc);
    }
    if decision.permits_completion() {
      let idx = (assoc - 1) as usize;
      let (next, transition) = self.inc[idx].complete_handshake(uid);
      self.inc[idx] = next;
      self.last_trans = match transition {
        | IncarnationTransition::InitialRegistration => "initial",
        | IncarnationTransition::Unchanged => "unchanged",
        | IncarnationTransition::NewIncarnation { .. } => "new_incarnation",
      };
    } else {
      self.last_trans = "none";
    }
  }

  fn apply_quarantine(&mut self, assoc: u32, uid: u64, harmless: bool) {
    let idx = (assoc - 1) as usize;
    self.quar[idx].insert(uid);
    if harmless {
      self.harmless[idx].insert(uid);
    }
    (self.last_reg, self.last_trans, self.last_delivery, self.last_sent_quarantined) = ("none", "none", "none", false);
  }

  fn apply_inbound_message(&mut self, assoc: u32, origin_uid: u64) {
    let idx = (assoc - 1) as usize;
    let status = if !self.quar[idx].contains(&origin_uid) {
      UidQuarantineStatus::NotQuarantined
    } else if self.harmless[idx].contains(&origin_uid) {
      UidQuarantineStatus::HarmlessQuarantined
    } else {
      UidQuarantineStatus::Quarantined
    };
    let decision = InboundDeliveryDecision::evaluate(
      origin_uid,
      assoc,
      self.uid_owner.get(&origin_uid).copied(),
      self.inc[idx].peer_uid(),
      status,
    );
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

fn replay_run(name: &str, steps: &[TraceState]) -> Result<(), String> {
  let mut harness = ModelHarness::new();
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
    };
    if actual != expected {
      return Err(format!("run {name} step {idx} diverged: actual={actual:?}, expected={expected:?}"));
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
    replay_run(name, steps).expect("positive Quint trace must match domain implementation");
  }
}

#[test]
fn remote_association_rejects_mutants() {
  let mutants = [
    ("reject_local_uid", include_str!("remote_association_reject_local_uid_traces.json")),
    ("collision_overwrites_owner", include_str!("remote_association_collision_overwrites_owner_traces.json")),
    ("deliver_quarantined_uid", include_str!("remote_association_deliver_quarantined_uid_traces.json")),
  ];
  for (mutant_name, raw_json) in mutants {
    let traces: BTreeMap<String, Vec<TraceState>> = serde_json::from_str(raw_json).expect("valid mutant trace fixture");
    assert!(!traces.is_empty(), "mutant {mutant_name} must contain at least one trace");
    for (run_name, steps) in &traces {
      assert!(
        replay_run(run_name, steps).is_err(),
        "mutant {mutant_name} ({run_name}) unexpectedly matched the real domain implementation"
      );
    }
  }
}
