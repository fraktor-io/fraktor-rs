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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteWatcherSpec.scala`
//! (Pekko v2.0.0) onto the sans-IO [`RemoteWatcher`] (#444).

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  remote_watcher::{RemoteActorRefId, RemoteWatcher, WatcherEffect, WatcherStats},
};
use fraktor_remote_port::RemoteClockPort;

#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

impl ManualClock {
  fn new() -> Self {
    Self(Rc::new(Cell::new(1_000_000)))
  }

  fn advance_ms(&self, ms: u64) {
    self.0.set(self.0.get() + ms * 1_000_000);
  }
}

impl RemoteClockPort for ManualClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

type Factory = Box<dyn FnMut() -> PhiAccrualFailureDetector<ManualClock>>;
type TestWatcher = RemoteWatcher<Factory, PhiAccrualFailureDetector<ManualClock>>;

fn new_watcher() -> (TestWatcher, ManualClock) {
  let clock = ManualClock::new();
  let settings = PhiAccrualSettings::default()
    .with_threshold(8.0)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(100)))
    .expect("valid settings")
    .with_acceptable_heartbeat_pause(Duration::from_secs(3));
  let clock_clone = clock.clone();
  let registry = FailureDetectorRegistry::new(Box::new(move || {
    PhiAccrualFailureDetector::new(settings, clock_clone.clone()).expect("valid detector")
  }) as Factory);
  (RemoteWatcher::new(registry), clock)
}

fn local_ref(name: &str, uid: u64) -> RemoteActorRefId {
  RemoteActorRefId::new(
    Address::with_host_port("pekko", "LocalSystem", "127.0.0.1", 2551),
    format!("/user/{name}"),
    uid,
  )
}

fn remote_ref(name: &str, uid: u64) -> RemoteActorRefId {
  RemoteActorRefId::new(
    Address::with_host_port("pekko", "RemoteSystem", "127.0.0.1", 2552),
    format!("/user/{name}"),
    uid,
  )
}

#[test]
fn have_correct_interaction_when_watching() {
  let (mut monitor, clock) = new_watcher();
  let (a1, a2) = (local_ref("a1", 1), local_ref("a2", 2));
  let (b1, b2) = (remote_ref("b1", 11), remote_ref("b2", 12));
  let remote_addr = b1.address().clone();

  let _ = monitor.watch_remote(b1.clone(), a1.clone());
  let _ = monitor.watch_remote(b2.clone(), a1.clone());
  let _ = monitor.watch_remote(b2.clone(), a2.clone());
  assert_eq!(monitor.stats(), WatcherStats::counts(3, 1));

  let tick1 = monitor.heartbeat_tick();
  assert!(tick1.contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));
  assert!(tick1.contains(&WatcherEffect::ScheduleExpectedFirstHeartbeat { address: remote_addr.clone() }));

  clock.advance_ms(100);
  let rsp = monitor.receive_heartbeat_rsp(&remote_addr, 777);
  assert_eq!(rsp.len(), 2);
  assert!(monitor.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));

  let _ = monitor.unwatch_remote(&b1, &a1);
  assert_eq!(monitor.stats(), WatcherStats::counts(2, 1));
  assert!(monitor.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));

  let _ = monitor.unwatch_remote(&b2, &a2);
  assert_eq!(monitor.stats(), WatcherStats::counts(1, 1));
  assert!(monitor.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));

  let (_, removed_last, _) = monitor.unwatch_remote(&b2, &a1);
  assert!(removed_last);
  assert_eq!(monitor.stats(), WatcherStats::EMPTY);
  assert!(monitor.heartbeat_tick().is_empty());
  assert!(monitor.heartbeat_tick().is_empty());
}

#[test]
fn generate_address_terminated_when_missing_heartbeats() {
  let (mut monitor, clock) = new_watcher();
  let a = local_ref("a4", 4);
  let b = remote_ref("b4", 14);
  let remote_addr = b.address().clone();
  let remote_uid = 404_u64;

  let _ = monitor.watch_remote(b, a);
  assert!(monitor.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));
  let _ = monitor.receive_heartbeat_rsp(&remote_addr, remote_uid);
  clock.advance_ms(1_000);
  assert!(monitor.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));
  let _ = monitor.receive_heartbeat_rsp(&remote_addr, remote_uid);

  clock.advance_ms(15_000);
  let effects = monitor.reap_unreachable();
  assert_eq!(
    effects,
    vec![
      WatcherEffect::Quarantine { address: remote_addr.clone(), uid: Some(remote_uid), harmless: false },
      WatcherEffect::PublishAddressTerminated { address: remote_addr },
    ]
  );
}

#[test]
fn generate_address_terminated_when_missing_first_heartbeat() {
  let (mut monitor, clock) = new_watcher();
  let a = local_ref("a5", 5);
  let b = remote_ref("b5", 15);
  let remote_addr = b.address().clone();

  let _ = monitor.watch_remote(b, a);
  let tick = monitor.heartbeat_tick();
  assert!(tick.contains(&WatcherEffect::ScheduleExpectedFirstHeartbeat { address: remote_addr.clone() }));
  assert!(tick.contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));

  clock.advance_ms(2_000);
  assert!(monitor.trigger_first_heartbeat(&remote_addr));
  clock.advance_ms(15_000);

  let effects = monitor.reap_unreachable();
  assert_eq!(
    effects,
    vec![
      WatcherEffect::Quarantine { address: remote_addr.clone(), uid: None, harmless: false },
      WatcherEffect::PublishAddressTerminated { address: remote_addr },
    ]
  );
}

#[test]
fn generate_address_terminated_for_new_watch_after_broken_connection_reestablished_and_broken_again() {
  let (mut monitor, clock) = new_watcher();
  let a = local_ref("a6", 6);
  let b = remote_ref("b6", 16);
  let c = remote_ref("c6", 26);
  let remote_addr = b.address().clone();
  let remote_uid = 606_u64;

  let _ = monitor.watch_remote(b.clone(), a.clone());
  let _ = monitor.heartbeat_tick();
  let _ = monitor.receive_heartbeat_rsp(&remote_addr, remote_uid);
  clock.advance_ms(1_000);
  let _ = monitor.receive_heartbeat_rsp(&remote_addr, remote_uid);
  clock.advance_ms(15_000);

  let first_reap = monitor.reap_unreachable();
  assert!(first_reap.contains(&WatcherEffect::PublishAddressTerminated { address: remote_addr.clone() }));
  assert!(first_reap.contains(&WatcherEffect::Quarantine {
    address: remote_addr.clone(),
    uid: Some(remote_uid),
    harmless: false,
  }));
  let _ = monitor.finish_address_terminated_publication();

  // Simulate remote actor termination clearing watches on that address.
  let _ = monitor.terminated(&b, true, true);
  assert_eq!(monitor.stats(), WatcherStats::EMPTY);

  // Connection comes back up and a new watch is established on the same address.
  let _ = monitor.watch_remote(c, a);
  assert!(monitor.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: remote_addr.clone() }));
  let _ = monitor.receive_heartbeat_rsp(&remote_addr, remote_uid);
  clock.advance_ms(1_000);
  let _ = monitor.receive_heartbeat_rsp(&remote_addr, remote_uid);
  assert!(monitor.reap_unreachable().is_empty());

  // Stop heartbeating again; a fresh AddressTerminated + Quarantine must be emitted.
  clock.advance_ms(15_000);
  let second_reap = monitor.reap_unreachable();
  assert_eq!(
    second_reap,
    vec![
      WatcherEffect::Quarantine { address: remote_addr.clone(), uid: Some(remote_uid), harmless: false },
      WatcherEffect::PublishAddressTerminated { address: remote_addr },
    ]
  );
}
