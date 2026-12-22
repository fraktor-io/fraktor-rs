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

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec,
  vec::Vec,
};
use fraktor_actor_kernel_domain::actor::Address;
use serde::Deserialize;

use super::RemoteDeathWatch;
use crate::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  remote_watcher::{RemoteActorRefId, WatchCommand, WatcherEffect, WatcherStats},
};

struct Detector;

impl FailureDetector for Detector {
  fn is_available(&self) -> bool {
    true
  }
  fn is_monitoring(&self) -> bool {
    false
  }
  fn heartbeat(&mut self) {}
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  first_a: bool,
  second_a: bool,
  first_b: bool,
  publishing: bool,
  published: bool,
  pending: usize,
  output: String,
}

struct Actors {
  a: RemoteActorRefId,
  b: RemoteActorRefId,
  first: RemoteActorRefId,
  second: RemoteActorRefId,
}

impl Actors {
  fn new() -> Self {
    let actor = |name, port, path, uid| {
      RemoteActorRefId::new(Address::with_host_port("pekko", name, "127.0.0.1", port), path, uid)
    };
    Self {
      a: actor("A", 2551, "/user/a", 1),
      b: actor("B", 2552, "/user/b", 2),
      first: actor("Local", 2553, "/user/first", 3),
      second: actor("Local", 2553, "/user/second", 4),
    }
  }

  fn apply(
    &self,
    runtime: &mut RemoteDeathWatch<fn() -> Detector, Detector>,
    action: &str,
  ) -> (Vec<WatcherEffect>, Vec<WatchCommand>) {
    let effects = match action {
      | "init" => vec![],
      | r#"change("a1", true)"# => runtime.watch(self.a.clone(), self.first.clone()),
      | r#"change("a2", true)"# => runtime.watch(self.a.clone(), self.second.clone()),
      | r#"change("b1", true)"# => runtime.watch(self.b.clone(), self.first.clone()),
      | r#"change("a1", false)"# => runtime.unwatch(&self.a, &self.first),
      | r#"change("a2", false)"# => runtime.unwatch(&self.a, &self.second),
      | r#"change("b1", false)"# => runtime.unwatch(&self.b, &self.first),
      | "publish" => runtime.watcher.reap_node_unreachable(self.a.address(), None).expect("publication available").1,
      | "deferWatch" => runtime.watcher.watch_remote(self.b.clone(), self.first.clone()).1,
      | "deferUnwatch" => runtime.watcher.unwatch_remote(&self.a, &self.first).2,
      | "finish" => return (vec![], runtime.watcher.finish_address_terminated_publication()),
      | _ => panic!("unknown action {action}"),
    };
    (effects, vec![])
  }

  fn expected(&self, output: &str) -> (Vec<WatcherEffect>, Vec<WatchCommand>) {
    let effects = match output {
      | "none" => vec![],
      | "watchA" => vec![WatcherEffect::SendWatch { watchee: self.a.clone() }],
      | "watchB" => vec![WatcherEffect::SendWatch { watchee: self.b.clone() }],
      | "unwatchA" => vec![WatcherEffect::SendUnwatch { watchee: self.a.clone() }],
      | "unwatchB" => vec![WatcherEffect::SendUnwatch { watchee: self.b.clone() }],
      | "publishA" => vec![
        WatcherEffect::Quarantine { address: self.a.address().clone(), uid: None, harmless: false },
        WatcherEffect::PublishAddressTerminated { address: self.a.address().clone() },
      ],
      | "watchBThenUnwatchA" => {
        return (
          vec![],
          vec![
            WatchCommand::Watch { watchee: self.b.clone(), watcher: self.first.clone() },
            WatchCommand::Unwatch { watchee: self.a.clone(), watcher: self.first.clone() },
          ],
        )
      },
      | _ => panic!("unknown output {output}"),
    };
    (effects, vec![])
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  field: &'static str,
}

fn replay(json: &str) -> Result<(), Divergence> {
  let traces: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).expect("subscription traces");
  assert!(!traces.is_empty(), "missing subscription runs");
  let actors = Actors::new();
  for (run, steps) in traces {
    assert_eq!(steps.first().map(|s| s.action.as_str()), Some("init"), "{run} step 0 action");
    let factory: fn() -> Detector = || Detector;
    let mut runtime = RemoteDeathWatch::new(FailureDetectorRegistry::new(factory));
    for (step, state) in steps.into_iter().enumerate() {
      let output = actors.apply(&mut runtime, &state.action);
      let watcher = runtime.watcher();
      let mut bindings = BTreeMap::new();
      for (active, target, local) in [
        (state.first_a, &actors.a, &actors.first),
        (state.second_a, &actors.a, &actors.second),
        (state.first_b, &actors.b, &actors.first),
      ] {
        if active {
          bindings
            .entry(target.address().clone())
            .or_insert_with(BTreeSet::new)
            .insert((local.clone(), target.clone()));
        }
      }
      let a = u32::from(state.first_a) + u32::from(state.second_a);
      let b = u32::from(state.first_b);
      let checks = [
        ("bindings", runtime.local_watches == bindings),
        ("stats", watcher.stats() == WatcherStats::counts((a + b) as usize, bindings.len())),
        ("peerA", watcher.node_state(actors.a.address()).watched_count() == a),
        ("peerB", watcher.node_state(actors.b.address()).watched_count() == b),
        ("publishing", watcher.is_publishing_address_terminated() == state.publishing),
        ("published", watcher.emitted_address_terminated_count(actors.a.address()) == u32::from(state.published)),
        ("pending", watcher.deferred_command_count() == state.pending),
        ("output", output == actors.expected(&state.output)),
      ];
      if let Some((field, _)) = checks.into_iter().find(|(_, matches)| !matches) {
        return Err(Divergence { run, step, action: state.action, field });
      }
    }
  }
  Ok(())
}

#[test]
fn remote_subscriptions_replay() {
  replay(include_str!("../../../tests/remote_subscriptions_traces.json")).unwrap();
}

#[test]
fn remote_subscriptions_reject_mutants() {
  for (json, run, step, action, field) in [
    (
      include_str!("../../../tests/remote_subscriptions_extra_watch_traces.json"),
      "sharedTest",
      2,
      r#"change("a1", true)"#,
      "output",
    ),
    (
      include_str!("../../../tests/remote_subscriptions_early_unwatch_traces.json"),
      "sharedTest",
      5,
      r#"change("a1", false)"#,
      "output",
    ),
    (include_str!("../../../tests/remote_subscriptions_undrained_traces.json"), "deferredTest", 5, "finish", "pending"),
  ] {
    assert_eq!(replay(json), Err(Divergence { run: run.into(), step, action: action.into(), field }));
  }
}
