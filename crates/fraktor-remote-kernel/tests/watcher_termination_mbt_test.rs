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

use std::collections::BTreeMap;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  remote_watcher::{RemoteActorRefId, RemoteWatcher, WatcherEffect},
};
use fraktor_remote_kernel_domain::remote_watcher::ReentrancyDecision;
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Set<T> {
  #[serde(rename = "#set")]
  members: Vec<T>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
  target: char,
  observer: char,
}

impl Binding {
  fn notification(&self, confirmed: bool, address: bool) -> WatcherEffect {
    WatcherEffect::NotifyTerminated {
      watchee: actor(self.target),
      watcher: actor(self.observer),
      existence_confirmed: confirmed,
      address_terminated: address,
    }
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Notice {
  binding: Binding,
  confirmed: bool,
  address: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Frame {
  action: String,
  active: Set<Binding>,
  sent: Set<char>,
  notices: Set<Notice>,
}

fn actor(name: char) -> RemoteActorRefId {
  let port = match name {
    | 'a' | 'b' => 2552,
    | 'c' => 2553,
    | 'x' | 'y' => 2551,
    | _ => panic!("unknown actor {name}"),
  };
  RemoteActorRefId::new(
    Address::with_host_port("pekko", "system", "127.0.0.1", port),
    format!("/user/{name}"),
    u64::from(name),
  )
}

type Watcher = RemoteWatcher<fn() -> StubDetector, StubDetector>;

fn apply(watcher: &mut Watcher, action: &str) -> Vec<WatcherEffect> {
  let (target, observer) = match action {
    | "init" => return vec![],
    | "watchA" => ('a', 'x'),
    | "watchAgain" => ('a', 'y'),
    | "watchB" => ('b', 'x'),
    | "watchC" => ('c', 'y'),
    | "confirmedA" => return watcher.terminated(&actor('a'), true, false),
    | "unconfirmedB" => return watcher.terminated(&actor('b'), false, false),
    | "lostA" => return watcher.terminated(&actor('a'), false, true),
    | "lostC" => return watcher.terminated(&actor('c'), true, true),
    | _ => panic!("unknown action {action}"),
  };
  let (decision, effects) = watcher.watch_remote(actor(target), actor(observer));
  assert_eq!(decision, ReentrancyDecision::ApplyImmediately, "{action} decision");
  effects
}

// Quint sets specify recipients without imposing delivery order. Consume each match once.
fn compare(field: &str, expected: Vec<WatcherEffect>, mut actual: Vec<WatcherEffect>) -> Result<(), String> {
  for effect in expected {
    let Some(index) = actual.iter().position(|item| *item == effect) else {
      return Err(format!("{field} missing {effect:?}, remaining {actual:?}"));
    };
    actual.swap_remove(index);
  }
  if !actual.is_empty() {
    return Err(format!("{field} unexpected {actual:?}"));
  }
  Ok(())
}

fn check_output(frame: &Frame, effects: Vec<WatcherEffect>) -> Result<(), String> {
  let (sent, notices) = effects.into_iter().partition(|e| matches!(e, WatcherEffect::SendWatch { .. }));
  compare(
    "sent",
    frame.sent.members.iter().map(|&name| WatcherEffect::SendWatch { watchee: actor(name) }).collect(),
    sent,
  )?;
  compare(
    "notices",
    frame.notices.members.iter().map(|n| n.binding.notification(n.confirmed, n.address)).collect(),
    notices,
  )
}

fn check_active(watcher: &mut Watcher, active: &[Binding]) -> Result<(), String> {
  let first = active.iter().filter(|w| w.target != 'c').count();
  let second = active.len() - first;
  let stats = watcher.stats();
  let counts = (stats.watching(), stats.watching_nodes());
  let expected = (active.len(), usize::from(first > 0) + usize::from(second > 0));
  if counts != expected {
    return Err(format!("active stats expected {expected:?}, got {counts:?}"));
  }
  for (name, count) in [('a', first), ('c', second)] {
    let actual = watcher.node_state(actor(name).address()).watched_count();
    if actual as usize != count {
      return Err(format!("active node {name} expected {count}, got {actual}"));
    }
  }
  for name in ['a', 'b', 'c'] {
    let expected = active.iter().filter(|w| w.target == name).map(|w| w.notification(true, false)).collect();
    compare("active", expected, watcher.terminated(&actor(name), true, false))?;
  }
  Ok(())
}

fn replay(json: &str) -> Result<(), String> {
  let traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("Quint traces");
  for (run, frames) in traces {
    // Probing the bindings consumes them, so rebuild each prefix on a fresh watcher.
    for (step, frame) in frames.iter().enumerate() {
      let mut watcher: Watcher = RemoteWatcher::new(FailureDetectorRegistry::new(|| StubDetector));
      for (index, input) in frames[..=step].iter().enumerate() {
        check_output(input, apply(&mut watcher, &input.action))
          .map_err(|err| format!("{run} step {index} {} {err}", input.action))?;
      }
      check_active(&mut watcher, &frame.active.members)
        .map_err(|err| format!("{run} step {step} {} {err}", frame.action))?;
    }
  }
  Ok(())
}

#[test]
fn watcher_termination_runs_replay() {
  replay(include_str!("watcher_termination_traces.json")).unwrap();
}

#[test]
fn watcher_termination_rejects_mutants() {
  for (trace, divergence) in [
    (
      include_str!("watcher_termination_missing_observer_traces.json"),
      "fanOutTest step 6 confirmedA notices unexpected",
    ),
    (include_str!("watcher_termination_address_notice_traces.json"), "addressLossTest step 3 lostA notices missing"),
    (include_str!("watcher_termination_retained_traces.json"), "fanOutTest step 6 confirmedA active stats"),
  ] {
    let error = replay(trace).unwrap_err();
    assert!(error.starts_with(divergence), "expected {divergence}, got {error}");
  }
}
