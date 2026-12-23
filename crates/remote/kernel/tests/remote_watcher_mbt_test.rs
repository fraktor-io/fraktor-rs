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

//! Replay of `specs/remote_watcher.qnt` on the sans-IO [`RemoteWatcher`] (#444).

mod support {
  mod quint_replay;

  pub(super) use quint_replay::{drive, Picks, Replayed};
}

use std::{collections::BTreeSet, mem::take};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  remote_watcher::{RemoteActorRefId, RemoteWatcher, WatchCommand, WatcherEffect},
};
use fraktor_remote_kernel_domain::remote_watcher::{ReentrancyDecision, UnreachableDecision};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, Picks, Replayed};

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

const NODES: [usize; 2] = [1, 2];

fn node(number: usize) -> Address {
  Address::with_host_port("pekko", &format!("Node{number}"), "127.0.0.1", 2550)
}

fn local_watcher() -> RemoteActorRefId {
  RemoteActorRefId::new(Address::with_host_port("pekko", "Local", "127.0.0.1", 2550), "/user/local", 1)
}

/// The nodes named by the effects that `select` picks.
fn nodes_of(effects: &[WatcherEffect], select: impl Fn(&WatcherEffect) -> Option<&Address>) -> BTreeSet<usize> {
  let named: Vec<&Address> = effects.iter().filter_map(select).collect();
  NODES.into_iter().filter(|number| named.contains(&&node(*number))).collect()
}

/// What the last action led to.
#[derive(Default)]
struct Outcome {
  heartbeats: BTreeSet<usize>,
  decision: Option<&'static str>,
  quarantines: BTreeSet<usize>,
  removed_last: bool,
}

struct Harness {
  watcher: RemoteWatcher<fn() -> StubDetector, StubDetector>,
  /// The watchees of each node, in the order of their watches.
  watchees: [Vec<RemoteActorRefId>; 2],
  next_uid: u64,
  /// The commands that wait for the end of the publication, in the order they came.
  deferred: Vec<WatchCommand>,
  outcome: Outcome,
}

impl Harness {
  fn new() -> Self {
    let factory: fn() -> StubDetector = || StubDetector;
    Self {
      watcher: RemoteWatcher::new(FailureDetectorRegistry::new(factory)),
      watchees: [Vec::new(), Vec::new()],
      next_uid: 1,
      deferred: Vec::new(),
      outcome: Outcome::default(),
    }
  }

  const fn label(decision: ReentrancyDecision) -> Option<&'static str> {
    Some(match decision {
      | ReentrancyDecision::ApplyImmediately => "apply",
      | ReentrancyDecision::DeferDuringPublication => "defer",
      | ReentrancyDecision::RejectStopped => "rejectStopped",
    })
  }

  fn watch(&mut self, number: usize) {
    let watchee = RemoteActorRefId::new(node(number), format!("/user/a{}", self.next_uid), self.next_uid);
    self.next_uid += 1;
    let (decision, _) = self.watcher.watch_remote(watchee.clone(), local_watcher());
    match decision {
      | ReentrancyDecision::ApplyImmediately => self.watchees[number - 1].push(watchee),
      | ReentrancyDecision::DeferDuringPublication => {
        self.deferred.push(WatchCommand::Watch { watchee, watcher: local_watcher() });
      },
      | ReentrancyDecision::RejectStopped => {},
    }
    self.outcome.decision = Self::label(decision);
  }

  fn unwatch(&mut self, number: usize) {
    let absent = RemoteActorRefId::new(node(number), "/user/absent", 0);
    let watchee = self.watchees[number - 1].last().cloned().unwrap_or(absent);
    let (decision, removed_last, _) = self.watcher.unwatch_remote(&watchee, &local_watcher());
    match decision {
      | ReentrancyDecision::ApplyImmediately => drop(self.watchees[number - 1].pop()),
      | ReentrancyDecision::DeferDuringPublication => {
        self.deferred.push(WatchCommand::Unwatch { watchee, watcher: local_watcher() });
      },
      | ReentrancyDecision::RejectStopped => {},
    }
    self.outcome.decision = Self::label(decision);
    self.outcome.removed_last = removed_last;
  }

  fn reap(&mut self, number: usize, uid: Option<u64>) {
    let (decision, effects) = self.watcher.reap_node_unreachable(&node(number), uid).expect("the watcher is idle");
    self.outcome.decision = Some(match decision {
      | UnreachableDecision::IgnoredUnwatched => "unwatched",
      | UnreachableDecision::EmitAddressTerminated { .. } => "report",
      | UnreachableDecision::AlreadyUnreachable => "alreadyUnreachable",
    });
    self.outcome.quarantines = nodes_of(&effects, |effect| match effect {
      | WatcherEffect::Quarantine { address, uid: Some(_), .. } => Some(address),
      | _ => None,
    });
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    self.outcome = Outcome::default();
    match action {
      | init if init.starts_with("init") => *self = Self::new(),
      | "watch" => self.watch(picks.get("watchedNode")),
      | "unwatch" => self.unwatch(picks.get("unwatchedNode")),
      | "heartbeatTick" => {
        let effects = self.watcher.heartbeat_tick();
        self.outcome.heartbeats = nodes_of(&effects, |effect| match effect {
          | WatcherEffect::SendHeartbeat { address } => Some(address),
          | _ => None,
        });
      },
      | "reap" => self.reap(picks.get("reapedNode"), picks.get::<bool>("knownUid").then_some(7)),
      | "finishPublication" => {
        // The caller sends the commands again; in the model they are later steps.
        assert_eq!(self.watcher.finish_address_terminated_publication(), take(&mut self.deferred));
      },
      | "stop" => {
        self.watcher.stop();
        self.deferred.clear();
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let per_node = |value: &dyn Fn(&Address) -> u32| {
      NODES.into_iter().map(|number| (number.to_string(), json!(value(&node(number))))).collect::<Value>()
    };
    let unreachable = |number: &usize| self.watcher.node_state(&node(*number)).reachability().is_unreachable();
    json!({
      "watched": per_node(&|address| self.watcher.node_state(address).watched_count()),
      "unreachable": NODES.into_iter().filter(unreachable).collect::<BTreeSet<_>>(),
      "emitted": per_node(&|address| self.watcher.emitted_address_terminated_count(address)),
      "stopped": self.watcher.is_stopped(),
      "publishing": self.watcher.is_publishing_address_terminated(),
      "deferred": self.watcher.deferred_command_count(),
      "heartbeats": self.outcome.heartbeats,
      "decision": self.outcome.decision.unwrap_or("none"),
      "quarantines": self.outcome.quarantines,
      "removedLast": self.outcome.removed_last,
    })
  }
}

fn config(init: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_watcher {init}"),
    gen_config: RunConfig {
      spec: "specs/remote_watcher.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(300),
      max_steps: Some(25),
      seed: "0x444".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watcher_matches_quint_spec() {
  let expected = ["finishPublication", "heartbeatTick", "init", "reap", "stop", "unwatch", "watch"];
  let (driver, log) = drive("init", Harness::new());
  assert_eq!(log.assert_followed(run_test(driver, config("init"))), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and only
/// on what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watcher_rejects_each_mutant() {
  for (init, action, governed) in [
    ("initNeverForgetsUnreachable", "watch", ["emitted", "unreachable"].as_slice()),
    ("initForgetsOnLastUnwatch", "unwatch", &["unreachable"]),
    ("initForgetsOnAnyWatch", "watch", &["emitted", "unreachable"]),
    ("initHeartbeatsUnwatched", "heartbeatTick", &["heartbeats"]),
    ("initHeartbeatsUnreachable", "heartbeatTick", &["heartbeats"]),
    ("initReportsTwice", "reap", &["decision", "emitted", "publishing", "quarantines"]),
  ] {
    let (driver, log) = drive(init, Harness::new());
    log.assert_rejected(run_test(driver, config(init)), &[action], governed);
  }
  for init in ["initAppliesDuringPublication", "initAppliesAfterStop"] {
    let (driver, log) = drive(init, Harness::new());
    let governed = ["decision", "deferred", "emitted", "removedLast", "unreachable", "watched"];
    log.assert_rejected(run_test(driver, config(init)), &["unwatch", "watch"], &governed);
    assert!(log.differing.borrow().contains("decision"), "`{init}` diverges on {:?}", log.differing.borrow());
  }
}
