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

//! Replay of `specs/interface/remote_watcher_contract.qnt` on the sans-IO [`RemoteWatcher`] (#444).

extern crate fraktor_remote_testkit;

mod support {
  mod deployment_watcher_replay;
  mod quint_replay;
  mod serializing_system;
  mod test_host;
  mod test_node;
  mod test_time;
  mod watcher_lifecycle;
  mod watcher_scheduler;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
}

use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  rc::Rc,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  remote_watcher::{RemoteActorRefId, RemoteWatcher, WatcherEffect},
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

/// Available until its node goes silent.
struct NodeDetector {
  node: usize,
  silent: Rc<RefCell<BTreeSet<usize>>>,
}

impl FailureDetector for NodeDetector {
  fn is_available(&self) -> bool {
    !self.silent.borrow().contains(&self.node)
  }

  fn is_monitoring(&self) -> bool {
    true
  }

  fn heartbeat(&mut self) {}
}

type Factory = Box<dyn FnMut() -> NodeDetector>;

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
  effects: Vec<WatcherEffect>,
  removed_last: bool,
}

struct Harness {
  watcher: RemoteWatcher<Factory, NodeDetector>,
  /// The watchees of each node, in the order of their watches.
  watchees: [Vec<RemoteActorRefId>; 2],
  next_uid: u64,
  /// The node whose failure detector the watcher creates next.
  heard: Rc<Cell<usize>>,
  silent: Rc<RefCell<BTreeSet<usize>>>,
  outcome: Outcome,
}

impl Harness {
  fn new() -> Self {
    let (heard, silent) = (Rc::new(Cell::new(0)), Rc::new(RefCell::new(BTreeSet::new())));
    let (node, all_silent) = (heard.clone(), silent.clone());
    let factory: Factory = Box::new(move || NodeDetector { node: node.get(), silent: all_silent.clone() });
    Self {
      watcher: RemoteWatcher::new(FailureDetectorRegistry::new(factory)),
      watchees: [Vec::new(), Vec::new()],
      next_uid: 1,
      heard,
      silent,
      outcome: Outcome::default(),
    }
  }

  fn watch(&mut self, number: usize) {
    let watchee = RemoteActorRefId::new(node(number), format!("/user/a{}", self.next_uid), self.next_uid);
    self.next_uid += 1;
    self.watcher.watch_remote(watchee.clone(), local_watcher());
    self.watchees[number - 1].push(watchee);
  }

  fn unwatch(&mut self, number: usize) {
    let absent = RemoteActorRefId::new(node(number), "/user/absent", 0);
    let watchee = self.watchees[number - 1].pop().unwrap_or(absent);
    self.outcome.removed_last = self.watcher.unwatch_remote(&watchee, &local_watcher()).0;
  }

  fn answer(&mut self, number: usize) {
    self.heard.set(number);
    self.outcome.effects = self.watcher.receive_heartbeat_rsp(&node(number), 7);
    let again = self.outcome.effects.len();
    assert!(again == 0 || again == self.watchees[number - 1].len(), "each watchee is watched again once");
  }

  fn reap(&mut self, silent: BTreeSet<usize>) {
    self.silent.replace(silent);
    self.outcome.effects = self.watcher.reap_unreachable();
    self.silent.take();
    for pair in self.outcome.effects.chunks(2) {
      let [WatcherEffect::Quarantine { address, harmless: false, .. }, WatcherEffect::PublishAddressTerminated { address: published }] =
        pair
      else {
        panic!("a node is quarantined and then reported, not {pair:?}")
      };
      assert_eq!(address, published);
    }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    self.outcome = Outcome::default();
    match action {
      | init if init.starts_with("init") => *self = Self::new(),
      | "watch" => self.watch(picks.get("watchedNode")),
      | "unwatch" => self.unwatch(picks.get("unwatchedNode")),
      | "heartbeatTick" => self.outcome.effects = self.watcher.heartbeat_tick(),
      | "answer" => self.answer(picks.get("answeringNode")),
      | "expectFirstAnswer" => {
        let number = picks.get("expectedNode");
        self.heard.set(number);
        self.watcher.trigger_first_heartbeat(&node(number));
      },
      | "reap" => self.reap(picks.get("silentNodes")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let per_node = |value: &dyn Fn(&Address) -> u32| {
      NODES.into_iter().map(|number| (number.to_string(), json!(value(&node(number))))).collect::<Value>()
    };
    let unreachable = |number: &usize| self.watcher.node_state(&node(*number)).reachability().is_unreachable();
    let effects = &self.outcome.effects;
    json!({
      "watched": per_node(&|address| self.watcher.node_state(address).watched_count()),
      "unreachable": NODES.into_iter().filter(unreachable).collect::<BTreeSet<_>>(),
      "heartbeats": nodes_of(effects, |effect| match effect {
        | WatcherEffect::SendHeartbeat { address } => Some(address),
        | _ => None,
      }),
      "rewatched": nodes_of(effects, |effect| match effect {
        | WatcherEffect::ReWatch { watchee } => Some(watchee.address()),
        | _ => None,
      }),
      "reported": nodes_of(effects, |effect| match effect {
        | WatcherEffect::PublishAddressTerminated { address } => Some(address),
        | _ => None,
      }),
      "quarantines": nodes_of(effects, |effect| match effect {
        | WatcherEffect::Quarantine { address, uid: Some(7), .. } => Some(address),
        | _ => None,
      }),
      "removedLast": self.outcome.removed_last,
    })
  }
}

fn config(init: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_watcher {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_watcher_contract.qnt".into(),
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
  let expected = ["answer", "expectFirstAnswer", "heartbeatTick", "init", "reap", "unwatch", "watch"];
  let (driver, log) = drive("init", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_watcher_contract/init")
  } else {
    run_test(driver, config("init"))
  };
  assert_eq!(log.assert_followed(outcome), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the action the rule is about, and only
/// on what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_watcher_rejects_each_mutant() {
  for (init, action, governed) in [
    ("initNeverForgetsUnreachable", "watch", ["unreachable"].as_slice()),
    ("initForgetsOnLastUnwatch", "unwatch", &["unreachable"]),
    ("initForgetsOnAnyWatch", "watch", &["unreachable"]),
    ("initHeartbeatsUnwatched", "heartbeatTick", &["heartbeats"]),
    ("initHeartbeatsUnreachable", "heartbeatTick", &["heartbeats"]),
    ("initReportsTwice", "reap", &["quarantines", "reported"]),
    ("initTakesLateAnswers", "answer", &["rewatched"]),
  ] {
    let (driver, log) = drive(init, Harness::new());
    let entry_id = format!("remote_watcher_contract/{init}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init)) };
    log.assert_rejected(outcome, &[action], governed);
  }
}
