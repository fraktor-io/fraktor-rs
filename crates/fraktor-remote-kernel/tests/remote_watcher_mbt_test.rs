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

//! 1:1 Quint MBT replay and negative controls for `remote_watcher.qnt` driving the
//! sans-IO [`RemoteWatcher`] runtime (#444).

use std::collections::BTreeMap;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  remote_watcher::{RemoteActorRefId, RemoteWatcher, WatcherEffect},
};
use fraktor_remote_kernel_domain::remote_watcher::{
  NodeReachability, RecoveryDecision, ReentrancyDecision, UnreachableDecision,
};
use serde::Deserialize;

struct StubDetector;

impl FailureDetector for StubDetector {
  fn is_available(&self) -> bool {
    true
  }

  fn is_monitoring(&self) -> bool {
    true
  }

  fn heartbeat(&mut self) {}
}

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

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  op: String,
  field: &'static str,
  expected: String,
  actual: String,
}

struct RuntimeHarness {
  watcher: RemoteWatcher<fn() -> StubDetector, StubDetector>,
  nodes: [Address; 2],
  local_watcher: RemoteActorRefId,
  active_refs: [Vec<RemoteActorRefId>; 2],
  next_ref_id: u64,
  last_heartbeat_sent: bool,
  last_unreachable_dec: &'static str,
  last_recovery_dec: &'static str,
  last_reentrancy_dec: &'static str,
  last_removed_last: bool,
  last_triggered_quarantine: bool,
}

impl RuntimeHarness {
  fn new() -> Self {
    let factory: fn() -> StubDetector = || StubDetector;
    Self {
      watcher: RemoteWatcher::new(FailureDetectorRegistry::new(factory)),
      nodes: [
        Address::with_host_port("pekko", "Node1", "127.0.0.1", 2551),
        Address::with_host_port("pekko", "Node2", "127.0.0.1", 2552),
      ],
      local_watcher: RemoteActorRefId::new(
        Address::with_host_port("pekko", "Local", "127.0.0.1", 2550),
        "/user/local",
        1,
      ),
      active_refs: [Vec::new(), Vec::new()],
      next_ref_id: 1,
      last_heartbeat_sent: false,
      last_unreachable_dec: "none",
      last_recovery_dec: "none",
      last_reentrancy_dec: "none",
      last_removed_last: false,
      last_triggered_quarantine: false,
    }
  }

  fn reach_label(r: NodeReachability) -> &'static str {
    match r {
      | NodeReachability::Reachable => "reachable",
      | NodeReachability::Unreachable => "unreachable",
      | NodeReachability::Quarantined => "quarantined",
    }
  }

  fn first_divergence(&self, s: &TraceState) -> Option<(&'static str, String, String)> {
    let state = |idx: usize| self.watcher.node_state(&self.nodes[idx]);
    let emitted = |idx: usize| self.watcher.emitted_address_terminated_count(&self.nodes[idx]);
    let w = [state(0).watched_count(), state(1).watched_count()];
    let r = [Self::reach_label(state(0).reachability()), Self::reach_label(state(1).reachability())];
    let deferred = u32::try_from(self.watcher.deferred_command_count()).expect("deferred count fits u32");
    [
      ("watched", format!("{:?}", [s.watched1.as_u32(), s.watched2.as_u32()]), format!("{w:?}")),
      ("reach", format!("{:?}", [s.reach1.as_str(), s.reach2.as_str()]), format!("{r:?}")),
      (
        "emitted",
        format!("{:?}", [s.emitted1.as_u32(), s.emitted2.as_u32()]),
        format!("{:?}", [emitted(0), emitted(1)]),
      ),
      ("stopped", s.stopped.to_string(), self.watcher.is_stopped().to_string()),
      ("publishing", s.publishing.to_string(), self.watcher.is_publishing_address_terminated().to_string()),
      ("deferred_ops", s.deferred_ops.as_u32().to_string(), deferred.to_string()),
      ("last_heartbeat_sent", s.last_heartbeat_sent.to_string(), self.last_heartbeat_sent.to_string()),
      ("last_unreachable_dec", s.last_unreachable_dec.clone(), self.last_unreachable_dec.to_string()),
      ("last_recovery_dec", s.last_recovery_dec.clone(), self.last_recovery_dec.to_string()),
      ("last_reentrancy_dec", s.last_reentrancy_dec.clone(), self.last_reentrancy_dec.to_string()),
      ("last_removed_last", s.last_removed_last.to_string(), self.last_removed_last.to_string()),
      (
        "last_triggered_quarantine",
        s.last_triggered_quarantine.to_string(),
        self.last_triggered_quarantine.to_string(),
      ),
    ]
    .into_iter()
    .find(|(_, expected, actual)| expected != actual)
  }

  fn apply(&mut self, state: &TraceState) {
    (self.last_heartbeat_sent, self.last_removed_last, self.last_triggered_quarantine) = (false, false, false);
    (self.last_unreachable_dec, self.last_recovery_dec, self.last_reentrancy_dec) = ("none", "none", "none");
    let idx = state.last_node.as_u32().saturating_sub(1) as usize;
    match state.last_op.as_str() {
      | "init" => *self = Self::new(),
      | "watch" => self.apply_watch(idx),
      | "unwatch" => self.apply_unwatch(idx),
      | "heartbeat_tick" => {
        let expected = WatcherEffect::SendHeartbeat { address: self.nodes[idx].clone() };
        self.last_heartbeat_sent = self.watcher.heartbeat_tick().contains(&expected);
      },
      | "reap_unreachable" => self.apply_reap(idx, state.last_has_uid),
      | "finish_publication" => {
        // The model treats deferred commands as handed back to the caller, which re-submits them as
        // later `watch` / `unwatch` steps, so the drained commands are not replayed here.
        self.watcher.finish_address_terminated_publication().clear();
      },
      | "quarantine" => self.watcher.quarantine_node(&self.nodes[idx]),
      | "recover_reachable" => self.apply_recover(idx),
      | "stop" => self.watcher.stop(),
      | other => panic!("unexpected Quint operation: {other}"),
    }
  }

  fn apply_watch(&mut self, idx: usize) {
    let id = self.next_ref_id;
    self.next_ref_id += 1;
    let watchee = RemoteActorRefId::new(self.nodes[idx].clone(), format!("/user/a{id}"), id);
    let (dec, _) = self.watcher.watch_remote(watchee.clone(), self.local_watcher.clone());
    if dec.applies_immediately() {
      self.active_refs[idx].push(watchee);
    }
    self.last_reentrancy_dec = Self::reentrancy_label(dec);
  }

  fn apply_unwatch(&mut self, idx: usize) {
    let target = self.active_refs[idx]
      .last()
      .cloned()
      .unwrap_or_else(|| RemoteActorRefId::new(self.nodes[idx].clone(), "/user/absent", 0));
    let (dec, removed_last, _) = self.watcher.unwatch_remote(&target, &self.local_watcher);
    if dec.applies_immediately() {
      self.active_refs[idx].pop();
    }
    self.last_removed_last = removed_last;
    self.last_reentrancy_dec = Self::reentrancy_label(dec);
  }

  fn apply_reap(&mut self, idx: usize, has_uid: bool) {
    let known_uid = has_uid.then_some(idx as u64 + 100);
    let (dec, _) =
      self.watcher.reap_node_unreachable(&self.nodes[idx], known_uid).expect("model enables reap only when idle");
    self.last_triggered_quarantine = dec.triggers_quarantine();
    self.last_unreachable_dec = match dec {
      | UnreachableDecision::IgnoredUnwatched => "ignored_unwatched",
      | UnreachableDecision::EmitAddressTerminated { .. } => "emit_address_terminated",
      | UnreachableDecision::AlreadyUnreachable => "already_unreachable",
      | UnreachableDecision::AlreadyQuarantined => "already_quarantined",
    };
  }

  fn apply_recover(&mut self, idx: usize) {
    let dec = self.watcher.recover_reachable(&self.nodes[idx]).expect("model enables recovery only before stop");
    self.last_recovery_dec = match dec {
      | RecoveryDecision::Recovered => "recovered",
      | RecoveryDecision::AlreadyReachable => "already_reachable",
      | RecoveryDecision::BlockedByQuarantine => "blocked_by_quarantine",
    };
  }

  const fn reentrancy_label(dec: ReentrancyDecision) -> &'static str {
    match dec {
      | ReentrancyDecision::ApplyImmediately => "apply",
      | ReentrancyDecision::DeferDuringPublication => "defer",
      | ReentrancyDecision::RejectStopped => "reject_stopped",
    }
  }
}

fn replay_run(steps: &[TraceState]) -> Result<(), Divergence> {
  let mut harness = RuntimeHarness::new();
  for (step, state) in steps.iter().enumerate() {
    harness.apply(state);
    if let Some((field, expected, actual)) = harness.first_divergence(state) {
      return Err(Divergence { step, op: state.last_op.clone(), field, expected, actual });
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
    assert_eq!(replay_run(steps), Ok(()), "positive Quint trace {name} must match runtime RemoteWatcher");
  }
}

fn assert_mutant(mutant: &str, raw: &str, step: usize, op: &str, field: &'static str, expected: &str, actual: &str) {
  let traces: BTreeMap<String, Vec<TraceState>> = serde_json::from_str(raw).expect("valid mutant fixture");
  assert_eq!(traces.len(), 1, "mutant {mutant} must contain one trace");
  for (run, steps) in &traces {
    let expected_divergence =
      Divergence { step, op: op.into(), field, expected: expected.into(), actual: actual.into() };
    assert_eq!(replay_run(steps), Err(expected_divergence), "mutant {mutant} ({run}) diverged at unexpected point");
  }
}

#[test]
fn remote_watcher_rejects_mutants() {
  assert_mutant(
    "heartbeat_unwatched",
    include_str!("remote_watcher_heartbeat_unwatched_traces.json"),
    1,
    "heartbeat_tick",
    "last_heartbeat_sent",
    "true",
    "false",
  );
  assert_mutant(
    "duplicate_address_terminated",
    include_str!("remote_watcher_duplicate_address_terminated_traces.json"),
    5,
    "reap_unreachable",
    "emitted",
    "[2, 0]",
    "[1, 0]",
  );
  assert_mutant(
    "recover_quarantined",
    include_str!("remote_watcher_recover_quarantined_traces.json"),
    5,
    "recover_reachable",
    "reach",
    "[\"reachable\", \"reachable\"]",
    "[\"quarantined\", \"reachable\"]",
  );
  assert_mutant(
    "reentrant_during_publish",
    include_str!("remote_watcher_reentrant_during_publish_traces.json"),
    3,
    "watch",
    "watched",
    "[1, 1]",
    "[1, 0]",
  );
}
