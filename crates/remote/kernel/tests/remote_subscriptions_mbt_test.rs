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

//! Replay of `specs/interface/remote_subscriptions_contract.qnt` on [`RemoteDeathWatch`] (#444).

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
}

use std::{cell::Cell, collections::BTreeSet, rc::Rc};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, WatcherEffect},
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

/// Available until the test says otherwise.
struct SharedDetector(Rc<Cell<bool>>);

impl FailureDetector for SharedDetector {
  fn is_available(&self) -> bool {
    self.0.get()
  }

  fn is_monitoring(&self) -> bool {
    true
  }

  fn heartbeat(&mut self) {}
}

type Factory = Box<dyn FnMut() -> SharedDetector>;

fn actor(system: &str, path: &str) -> RemoteActorRefId {
  RemoteActorRefId::new(Address::with_host_port("pekko", system, "127.0.0.1", 2550), path, 1)
}

/// The watched actor and the watcher that the spec calls `watch`.
fn pair(watch: &str) -> (RemoteActorRefId, RemoteActorRefId) {
  match watch {
    | "a1" => (actor("A", "/user/a"), actor("Local", "/user/first")),
    | "a2" => (actor("A", "/user/a"), actor("Local", "/user/second")),
    | "b1" => (actor("B", "/user/b"), actor("Local", "/user/first")),
    | other => panic!("the spec has no watch `{other}`"),
  }
}

struct Harness {
  death_watch: RemoteDeathWatch<Factory, SharedDetector>,
  available: Rc<Cell<bool>>,
  sent: &'static str,
  terminated: BTreeSet<&'static str>,
}

impl Harness {
  fn new() -> Self {
    let available = Rc::new(Cell::new(true));
    let shared = available.clone();
    let factory: Factory = Box::new(move || SharedDetector(shared.clone()));
    Self {
      death_watch: RemoteDeathWatch::new(FailureDetectorRegistry::new(factory)),
      available,
      sent: "none",
      terminated: BTreeSet::new(),
    }
  }

  fn change(&mut self, watch: &str, add: bool) {
    let (watchee, watcher) = pair(watch);
    let effects =
      if add { self.death_watch.watch(watchee, watcher) } else { self.death_watch.unwatch(&watchee, &watcher) };
    let on_a = |watchee: &RemoteActorRefId| *watchee == pair("a1").0;
    self.sent = match effects.as_slice() {
      | [] => "none",
      | [WatcherEffect::SendWatch { watchee }] if on_a(watchee) => "watchA",
      | [WatcherEffect::SendWatch { .. }] => "watchB",
      | [WatcherEffect::SendUnwatch { watchee }] if on_a(watchee) => "unwatchA",
      | [WatcherEffect::SendUnwatch { .. }] => "unwatchB",
      | other => panic!("unexpected effects {other:?}"),
    };
  }

  fn reap(&mut self) {
    // Only a node that answered has a failure detector, so B stays available.
    self.death_watch.receive_heartbeat_rsp(pair("a1").0.address(), 7);
    self.available.set(false);
    let events = self.death_watch.reap_unreachable();
    self.available.set(true);
    for event in events {
      if let DeathWatchEvent::Terminated { watcher, watchee, address_terminated: true, .. } = event {
        let told = ["a1", "a2", "b1"].into_iter().find(|&watch| pair(watch) == (watchee.clone(), watcher.clone()));
        assert!(self.terminated.insert(told.expect("a watch of the spec")), "told twice");
      }
    }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    self.sent = "none";
    self.terminated.clear();
    match action {
      | "init" => *self = Self::new(),
      | "change" => self.change(&picks.get::<String>("watch"), picks.get("add")),
      | "sendsEveryWatch" => self.change(&picks.get::<String>("extraWatch"), true),
      | "sendsEveryUnwatch" => self.change(&picks.get::<String>("extraUnwatch"), false),
      | "staysUnreachable" => self.change(&picks.get::<String>("lateWatch"), true),
      | "reap" | "tellsOneWatcher" => self.reap(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let node = |watch| self.death_watch.watcher().node_state(pair(watch).0.address());
    json!({
      "watchedA": node("a1").watched_count(),
      "watchedB": node("b1").watched_count(),
      "unreachable": node("a1").reachability().is_unreachable(),
      "sent": self.sent,
      "terminated": self.terminated,
    })
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_subscriptions {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_subscriptions_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(300),
      max_steps: Some(25),
      seed: "0x444".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_subscriptions_match_quint_spec() {
  let expected = ["change", "init", "reap"];
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_subscriptions_contract/init")
  } else {
    run_test(driver, config("step"))
  };
  assert_eq!(log.assert_followed(outcome), expected.map(str::to_owned).into());
}

/// Every walk below also takes one broken action. The replay must stop there, and only on what the
/// broken rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_subscriptions_reject_each_mutant() {
  for (step, action, governed) in [
    ("mutantSendsEveryWatchStep", "sendsEveryWatch", ["sent"]),
    ("mutantSendsEveryUnwatchStep", "sendsEveryUnwatch", ["sent"]),
    ("mutantStaysUnreachableStep", "staysUnreachable", ["unreachable"]),
    ("mutantTellsOneWatcherStep", "tellsOneWatcher", ["terminated"]),
  ] {
    let (driver, log) = drive(step, Harness::new());
    let entry_id = format!("remote_subscriptions_contract/{step}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
    log.assert_rejected(outcome, &[action], &governed);
  }
}
