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

//! Live-node `RemoteDeathWatch` paths and stopped / publishing guards of `RemoteWatcher` (#444).

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, RemoteWatcher, WatcherEffect, WatcherStats},
};
use fraktor_remote_port::RemoteClockPort;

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
  assert!(!dw.watcher().is_publishing_address_terminated());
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

#[test]
fn watcher_ignores_reap_quarantine_and_recovery_when_disabled_by_the_model() {
  let clock = ManualClock(Rc::new(Cell::new(1_000_000)));
  let mut watcher = RemoteWatcher::new(registry(&clock));
  let (node1, node2) = (
    remote("b", 11),
    RemoteActorRefId::new(Address::with_host_port("pekko", "Other", "127.0.0.1", 2553), "/user/c", 12),
  );
  watcher.watch_remote(node1.clone(), local("w", 1));
  watcher.watch_remote(node2.clone(), local("w", 1));
  assert!(watcher.reap_node_unreachable(node1.address(), Some(5)).is_some());
  assert!(watcher.reap_node_unreachable(node2.address(), Some(6)).is_none(), "reap is disabled while publishing");
  assert!(watcher.node_state(node2.address()).reachability().is_reachable());

  watcher.finish_address_terminated_publication();
  watcher.stop();
  assert!(watcher.reap_node_unreachable(node2.address(), Some(6)).is_none());
  assert_eq!(watcher.recover_reachable(node1.address()), None);
  watcher.quarantine_node(node1.address());
  assert!(watcher.node_state(node1.address()).reachability().is_unreachable());
}
