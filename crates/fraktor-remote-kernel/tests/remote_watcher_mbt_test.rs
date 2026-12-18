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

//! 1:1 Quint MBT replay and negative controls for `remote_watcher.qnt` (#444).

use std::collections::BTreeMap;

use fraktor_remote_kernel_domain::remote_watcher::{
  NodeReachability, RecoveryDecision, ReentrancyDecision, UnreachableDecision, WatchedNodeState,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct BigInt {
  #[serde(rename = "#bigint")]
  raw: String,
}

impl BigInt {
  fn as_u32(&self) -> u32 {
    self.raw.parse().expect("valid u32 Quint #bigint")
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceState {
  watched1: BigInt,
  watched2: BigInt,
  reach1: String,
  reach2: String,
  emitted1: BigInt,
  emitted2: BigInt,
  stopped: bool,
  publishing: bool,
  deferred_ops: BigInt,
  last_op: String,
  last_node: BigInt,
  last_has_uid: bool,
  last_heartbeat_sent: bool,
  last_unreachable_dec: String,
  last_recovery_dec: String,
  last_reentrancy_dec: String,
  last_removed_last: bool,
  last_triggered_quarantine: bool,
}

#[derive(Default)]
struct ModelHarness {
  nodes: [WatchedNodeState; 2],
  emitted: [u32; 2],
  stopped: bool,
  publishing: bool,
  deferred_ops: u32,
  last_heartbeat_sent: bool,
  last_unreachable_dec: &'static str,
  last_recovery_dec: &'static str,
  last_reentrancy_dec: &'static str,
  last_removed_last: bool,
  last_triggered_quarantine: bool,
}

impl ModelHarness {
  fn new() -> Self {
    Self { last_unreachable_dec: "none", last_recovery_dec: "none", last_reentrancy_dec: "none", ..Self::default() }
  }

  fn reach_label(r: NodeReachability) -> &'static str {
    match r {
      | NodeReachability::Reachable => "reachable",
      | NodeReachability::Unreachable => "unreachable",
      | NodeReachability::Quarantined => "quarantined",
    }
  }

  fn first_divergence(&self, s: &TraceState) -> Option<&'static str> {
    let w = [self.nodes[0].watched_count(), self.nodes[1].watched_count()];
    let r = [Self::reach_label(self.nodes[0].reachability()), Self::reach_label(self.nodes[1].reachability())];
    [
      (w == [s.watched1.as_u32(), s.watched2.as_u32()], "watched"),
      (r == [s.reach1.as_str(), s.reach2.as_str()], "reach"),
      (self.emitted == [s.emitted1.as_u32(), s.emitted2.as_u32()], "emitted"),
      (self.stopped == s.stopped, "stopped"),
      (self.publishing == s.publishing, "publishing"),
      (self.deferred_ops == s.deferred_ops.as_u32(), "deferred_ops"),
      (self.last_heartbeat_sent == s.last_heartbeat_sent, "last_heartbeat_sent"),
      (self.last_unreachable_dec == s.last_unreachable_dec.as_str(), "last_unreachable_dec"),
      (self.last_recovery_dec == s.last_recovery_dec.as_str(), "last_recovery_dec"),
      (self.last_reentrancy_dec == s.last_reentrancy_dec.as_str(), "last_reentrancy_dec"),
      (self.last_removed_last == s.last_removed_last, "last_removed_last"),
      (self.last_triggered_quarantine == s.last_triggered_quarantine, "last_triggered_quarantine"),
    ]
    .into_iter()
    .find_map(|(ok, field)| (!ok).then_some(field))
  }

  fn apply(&mut self, state: &TraceState) {
    (self.last_heartbeat_sent, self.last_removed_last, self.last_triggered_quarantine) = (false, false, false);
    (self.last_unreachable_dec, self.last_recovery_dec, self.last_reentrancy_dec) = ("none", "none", "none");
    let idx = state.last_node.as_u32().saturating_sub(1) as usize;
    match state.last_op.as_str() {
      | "init" => *self = Self::new(),
      | "watch" => self.apply_watch_cmd(idx, true),
      | "unwatch" => self.apply_watch_cmd(idx, false),
      | "heartbeat_tick" => {
        self.last_heartbeat_sent = self.nodes[idx].should_send_heartbeat(self.stopped, self.publishing)
      },
      | "reap_unreachable" => self.apply_reap(idx, state.last_has_uid),
      | "finish_publication" => (self.publishing, self.deferred_ops) = (false, 0),
      | "quarantine" => self.nodes[idx] = self.nodes[idx].mark_quarantined(),
      | "recover_reachable" => self.apply_recover(idx),
      | "stop" => (self.stopped, self.publishing, self.deferred_ops) = (true, false, 0),
      | other => panic!("unexpected Quint operation: {other}"),
    }
  }

  fn apply_watch_cmd(&mut self, idx: usize, is_watch: bool) {
    self.last_reentrancy_dec = match ReentrancyDecision::evaluate(self.stopped, self.publishing) {
      | ReentrancyDecision::ApplyImmediately if is_watch => {
        self.nodes[idx] = self.nodes[idx].register_watch();
        "apply"
      },
      | ReentrancyDecision::ApplyImmediately => {
        let prev = self.nodes[idx].reachability();
        let (next, removed_last) = self.nodes[idx].unregister_watch();
        (self.nodes[idx], self.last_removed_last) = (next, removed_last);
        if removed_last && !prev.is_quarantined() {
          self.emitted[idx] = 0;
        }
        "apply"
      },
      | ReentrancyDecision::DeferDuringPublication => {
        self.deferred_ops += 1;
        "defer"
      },
      | ReentrancyDecision::RejectStopped => "reject_stopped",
    };
  }

  fn apply_reap(&mut self, idx: usize, has_uid: bool) {
    let (next, dec) = self.nodes[idx].mark_unreachable(has_uid);
    (self.nodes[idx], self.last_triggered_quarantine) = (next, dec.triggers_quarantine());
    if dec.emits_address_terminated() {
      (self.emitted[idx], self.publishing) = (self.emitted[idx] + 1, true);
    }
    self.last_unreachable_dec = match dec {
      | UnreachableDecision::IgnoredUnwatched => "ignored_unwatched",
      | UnreachableDecision::EmitAddressTerminated { .. } => "emit_address_terminated",
      | UnreachableDecision::AlreadyUnreachable => "already_unreachable",
      | UnreachableDecision::AlreadyQuarantined => "already_quarantined",
    };
  }

  fn apply_recover(&mut self, idx: usize) {
    let (next, dec) = self.nodes[idx].mark_reachable();
    self.nodes[idx] = next;
    self.emitted[idx] = if dec.cleared_unreachable() { 0 } else { self.emitted[idx] };
    self.last_recovery_dec = match dec {
      | RecoveryDecision::Recovered => "recovered",
      | RecoveryDecision::AlreadyReachable => "already_reachable",
      | RecoveryDecision::BlockedByQuarantine => "blocked_by_quarantine",
    };
  }
}

fn replay_run(steps: &[TraceState]) -> Result<(), (usize, String, &'static str)> {
  let mut harness = ModelHarness::new();
  for (idx, step) in steps.iter().enumerate() {
    harness.apply(step);
    if let Some(field) = harness.first_divergence(step) {
      return Err((idx, step.last_op.clone(), field));
    }
  }
  Ok(())
}

#[test]
fn remote_watcher_runs_replay() {
  let traces: BTreeMap<String, Vec<TraceState>> =
    serde_json::from_str(include_str!("remote_watcher_traces.json")).expect("valid positive trace fixture");
  assert_eq!(traces.len(), 5, "all 5 Quint positive runs must be replayed");
  for (name, steps) in &traces {
    assert_eq!(replay_run(steps), Ok(()), "positive Quint trace {name} must match domain implementation");
  }
}

fn assert_mutant(mutant: &str, raw: &str, expected: (usize, &str, &str)) {
  let traces: BTreeMap<String, Vec<TraceState>> = serde_json::from_str(raw).expect("valid mutant fixture");
  assert_eq!(traces.len(), 1, "mutant {mutant} must contain one trace");
  for (run, steps) in &traces {
    let (step, op, field) = replay_run(steps).unwrap_err();
    assert_eq!((step, op.as_str(), field), expected, "mutant {mutant} ({run}) diverged at unexpected point");
  }
}

#[test]
fn remote_watcher_rejects_mutants() {
  assert_mutant(
    "heartbeat_unwatched",
    include_str!("remote_watcher_heartbeat_unwatched_traces.json"),
    (1, "heartbeat_tick", "last_heartbeat_sent"),
  );
  assert_mutant(
    "duplicate_address_terminated",
    include_str!("remote_watcher_duplicate_address_terminated_traces.json"),
    (5, "reap_unreachable", "emitted"),
  );
  assert_mutant(
    "recover_quarantined",
    include_str!("remote_watcher_recover_quarantined_traces.json"),
    (5, "recover_reachable", "reach"),
  );
  assert_mutant(
    "reentrant_during_publish",
    include_str!("remote_watcher_reentrant_during_publish_traces.json"),
    (3, "watch", "watched"),
  );
}
