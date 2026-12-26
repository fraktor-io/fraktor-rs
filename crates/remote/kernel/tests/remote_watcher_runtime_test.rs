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

//! Live-node `RemoteDeathWatch` paths and the reap of `RemoteWatcher` (#444).

extern crate fraktor_remote_testkit;

use std::{cell::Cell, collections::BTreeMap, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, RemoteWatcher, WatcherEffect, WatcherStats},
};
use fraktor_remote_port::RemoteClockPort;
use serde::Deserialize;

#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

impl ManualClock {
  fn advance_ms(&self, ms: u64) {
    self.0.set(self.0.get() + ms * 1_000_000);
  }
}

impl RemoteClockPort for ManualClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

type Detector = PhiAccrualFailureDetector<ManualClock>;
type Factory = Box<dyn FnMut() -> Detector>;

fn registry(clock: &ManualClock) -> FailureDetectorRegistry<Address, Factory, Detector> {
  let settings = PhiAccrualSettings::default()
    .with_threshold(8.0)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(100)))
    .expect("valid settings")
    .with_acceptable_heartbeat_pause(Duration::from_secs(3));
  let clock = clock.clone();
  FailureDetectorRegistry::new(
    Box::new(move || Detector::new(settings, clock.clone()).expect("valid detector")) as Factory
  )
}

fn new_death_watch() -> (RemoteDeathWatch<Factory, Detector>, ManualClock) {
  let clock = ManualClock(Rc::new(Cell::new(1_000_000)));
  (RemoteDeathWatch::new(registry(&clock)), clock)
}

fn remote_addr() -> Address {
  Address::with_host_port("pekko", "RemoteSystem", "127.0.0.1", 2552)
}

fn local(name: &str, uid: u64) -> RemoteActorRefId {
  RemoteActorRefId::new(
    Address::with_host_port("pekko", "LocalSystem", "127.0.0.1", 2551),
    format!("/user/{name}"),
    uid,
  )
}

fn remote(name: &str, uid: u64) -> RemoteActorRefId {
  RemoteActorRefId::new(remote_addr(), format!("/user/{name}"), uid)
}

#[test]
fn death_watch_keeps_heartbeating_node_and_quarantines_known_uid_when_it_stops() {
  let (mut dw, clock) = new_death_watch();
  let (watcher, watchee) = (local("w", 1), remote("b", 11));
  dw.watch(watchee.clone(), watcher.clone());
  assert!(dw.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr() }));
  assert_eq!(dw.receive_heartbeat_rsp(&remote_addr(), 77), vec![WatcherEffect::ReWatch { watchee: watchee.clone() }]);
  clock.advance_ms(1_000);
  assert!(dw.receive_heartbeat_rsp(&remote_addr(), 77).is_empty());
  assert!(dw.reap_unreachable().is_empty(), "a heartbeating node is not reaped");

  clock.advance_ms(15_000);
  assert_eq!(
    dw.reap_unreachable(),
    vec![
      DeathWatchEvent::DetectedUnreachable { address: remote_addr() },
      DeathWatchEvent::Quarantine { address: remote_addr(), uid: 77 },
      DeathWatchEvent::Terminated { watcher, watchee, existence_confirmed: false, address_terminated: true },
    ]
  );
}

#[test]
fn death_watch_unwatch_stops_heartbeats_and_address_terminated_delivery() {
  let (mut dw, _clock) = new_death_watch();
  let (watcher, watchee) = (local("w", 1), remote("b", 11));
  dw.watch(watchee.clone(), watcher.clone());
  assert_eq!(dw.unwatch(&watchee, &watcher), vec![WatcherEffect::SendUnwatch { watchee }]);
  assert_eq!(dw.watcher().stats(), WatcherStats::EMPTY);
  assert!(dw.heartbeat_tick().is_empty());
  assert!(dw.handle_unknown_host(&remote_addr()).is_empty());
}

#[test]
fn death_watch_forwards_remote_termination_to_every_local_watcher_once() {
  let (mut dw, _clock) = new_death_watch();
  let (w1, w2, watchee) = (local("w1", 1), local("w2", 2), remote("b", 11));
  dw.watch(watchee.clone(), w1.clone());
  dw.watch(watchee.clone(), w2.clone());
  let terminated = |watcher| DeathWatchEvent::Terminated {
    watcher,
    watchee: watchee.clone(),
    existence_confirmed: true,
    address_terminated: false,
  };
  assert_eq!(dw.terminated(&watchee, true), vec![terminated(w1), terminated(w2)]);
  assert_eq!(dw.watcher().stats(), WatcherStats::EMPTY);
  assert!(dw.handle_unknown_host(&remote_addr()).is_empty(), "terminated bindings are not notified again");
}

#[test]
fn death_watch_completes_identify_once_and_never_answers_it_again_as_unknown_host() {
  let (mut dw, _clock) = new_death_watch();
  let target = remote("b", 11);
  dw.send_identify(&target, "answered");
  dw.send_identify(&target, "open");
  let answered = DeathWatchEvent::ActorIdentity { correlation_id: "answered".into(), actor_ref: Some(target.clone()) };
  assert_eq!(dw.receive_actor_identity(&remote_addr(), "answered", Some(target.clone())), Some(answered));
  assert_eq!(dw.receive_actor_identity(&remote_addr(), "answered", Some(target)), None, "a reply completes once");
  assert_eq!(
    dw.handle_unknown_host(&remote_addr()),
    vec![DeathWatchEvent::ActorIdentity { correlation_id: "open".into(), actor_ref: None }]
  );
}

/// `reapUnreachable` finishes one node before it looks at the next (`RemoteWatcher.scala:195-203`), and
/// the actor takes the next message right after it.
#[test]
fn the_watcher_takes_every_command_right_after_a_reap() {
  let clock = ManualClock(Rc::new(Cell::new(1_000_000)));
  let mut watcher = RemoteWatcher::new(registry(&clock));
  let (node1, node2) = (
    remote("b", 11),
    RemoteActorRefId::new(Address::with_host_port("pekko", "Other", "127.0.0.1", 2553), "/user/c", 12),
  );
  watcher.watch_remote(node1.clone(), local("w", 1));
  watcher.watch_remote(node2.clone(), local("w", 1));
  watcher.receive_heartbeat_rsp(node1.address(), 5);
  watcher.receive_heartbeat_rsp(node2.address(), 6);
  clock.advance_ms(15_000);
  let expected: BTreeMap<Address, u64> = [(node1.address().clone(), 5), (node2.address().clone(), 6)].into();
  let expected: Vec<WatcherEffect> = expected
    .into_iter()
    .flat_map(|(address, uid)| {
      [
        WatcherEffect::Quarantine { address: address.clone(), uid: Some(uid), harmless: false },
        WatcherEffect::PublishAddressTerminated { address },
      ]
    })
    .collect();
  assert_eq!(watcher.reap_unreachable(), expected);
  assert_eq!(
    watcher.unwatch_remote(&node2, &local("w", 1)),
    (true, vec![WatcherEffect::SendUnwatch { watchee: node2.clone() }])
  );
  assert_eq!(watcher.watch_remote(node2.clone(), local("w", 1)), [WatcherEffect::SendWatch { watchee: node2 }]);
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HeartbeatTrace {
  two_peers_test: Vec<HeartbeatStep>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HeartbeatStep {
  action: String,
  watched_a: bool,
  watched_b: bool,
  schedule_a: bool,
  schedule_b: bool,
  send_a: bool,
  send_b: bool,
  triggered: bool,
}

impl HeartbeatStep {
  fn expected_effects(&self, a: &Address, b: &Address) -> Vec<WatcherEffect> {
    let mut effects = Vec::new();
    for (address, schedule, send) in [(a, self.schedule_a, self.send_a), (b, self.schedule_b, self.send_b)] {
      if schedule {
        effects.push(WatcherEffect::ScheduleExpectedFirstHeartbeat { address: address.clone() });
      }
      if send {
        effects.push(WatcherEffect::SendHeartbeat { address: address.clone() });
      }
    }
    effects
  }
}

fn replay_heartbeats(json: &str) -> Result<(), String> {
  let trace: HeartbeatTrace = serde_json::from_str(json).expect("heartbeat trace");
  let (mut dw, _clock) = new_death_watch();
  let watcher = local("observer", 1);
  let a = remote("a", 11);
  let b = RemoteActorRefId::new(Address::with_host_port("pekko", "RemoteSystem", "127.0.0.1", 2553), "/user/b", 12);
  assert_eq!(trace.two_peers_test.len(), 12, "twoPeersTest step count");
  for (index, step) in trace.two_peers_test.iter().enumerate() {
    let at = format!("step {index} {}", step.action);
    let mut triggered = false;
    match step.action.as_str() {
      | "init" if index == 0 => {},
      | "tick" => {},
      | "watchA" | "watchB" => {
        let peer = if step.action == "watchA" { &a } else { &b };
        assert_eq!(
          dw.watch(peer.clone(), watcher.clone()),
          [WatcherEffect::SendWatch { watchee: peer.clone() }],
          "{at} watch"
        );
      },
      | "unwatchA" | "unwatchB" => {
        let peer = if step.action == "unwatchA" { &a } else { &b };
        assert_eq!(dw.unwatch(peer, &watcher), [WatcherEffect::SendUnwatch { watchee: peer.clone() }], "{at} unwatch");
      },
      | "timerA" => triggered = dw.trigger_first_heartbeat(a.address()),
      | _ => panic!("unexpected action at {at}"),
    }
    let actual = dw.heartbeat_tick();
    for (peer, watched) in [(&a, step.watched_a), (&b, step.watched_b)] {
      assert_eq!(dw.watcher().node_state(peer.address()).watched_count(), u32::from(watched), "{at} watched {peer:?}");
    }
    assert_eq!(triggered, step.triggered, "{at} triggered");
    let expected = step.expected_effects(a.address(), b.address());
    if actual != expected {
      return Err(format!("{at} heartbeat effects expected {expected:?}, actual {actual:?}"));
    }
  }
  Ok(())
}

#[test]
fn death_watch_heartbeat_replay() {
  replay_heartbeats(include_str!("death_watch_heartbeat_traces.json")).unwrap();
}

#[test]
fn death_watch_heartbeat_rejects_mutants() {
  for (json, divergence) in [
    (include_str!("death_watch_heartbeat_skip_first_traces.json"), "step 1 watchA"),
    (include_str!("death_watch_heartbeat_drop_remaining_traces.json"), "step 6 unwatchA"),
    (include_str!("death_watch_heartbeat_skip_timer_traces.json"), "step 3 watchB"),
  ] {
    let error = replay_heartbeats(json).expect_err("mutated heartbeat effects must diverge");
    assert!(error.starts_with(&format!("{divergence} heartbeat effects")), "{error}");
  }
}

// `RemoteWatcher.scala:239-247`: the first watch of a node forgets that it was unreachable.
#[test]
fn an_unreachable_node_is_monitored_again_after_a_new_watch() {
  let clock = ManualClock(Rc::new(Cell::new(1_000_000)));
  let mut watcher = RemoteWatcher::new(registry(&clock));
  let node = remote_addr();
  let heartbeat = WatcherEffect::SendHeartbeat { address: node.clone() };
  watcher.watch_remote(remote("b", 11), local("w", 1));
  watcher.receive_heartbeat_rsp(&node, 5);
  clock.advance_ms(15_000);
  let effects = watcher.reap_unreachable();
  assert!(effects.contains(&WatcherEffect::Quarantine { address: node.clone(), uid: Some(5), harmless: false }));
  watcher.watch_remote(remote("c", 12), local("w", 1));
  assert!(!watcher.heartbeat_tick().contains(&heartbeat), "another watch while the node is watched changes nothing");
  watcher.terminated(&remote("b", 11), true, true);
  watcher.terminated(&remote("c", 12), true, true);
  assert!(watcher.node_state(&node).reachability().is_unreachable(), "only a new watch forgets it");

  watcher.watch_remote(remote("d", 13), local("w", 1));
  assert!(watcher.heartbeat_tick().contains(&heartbeat));
}

// `RemoteWatcher.scala:179-193`: an answer counts only while the node is watched and not unreachable.
#[test]
fn a_late_answer_of_an_unreachable_node_does_nothing() {
  let clock = ManualClock(Rc::new(Cell::new(1_000_000)));
  let mut watcher = RemoteWatcher::new(registry(&clock));
  let node = remote_addr();
  watcher.watch_remote(remote("b", 11), local("w", 1));
  assert!(watcher.trigger_first_heartbeat(&node));
  clock.advance_ms(15_000);
  assert_eq!(watcher.reap_unreachable().len(), 2);

  assert_eq!(watcher.receive_heartbeat_rsp(&node, 5), []);
  assert!(watcher.node_state(&node).reachability().is_unreachable());
  assert_eq!(watcher.heartbeat_tick(), []);
}
