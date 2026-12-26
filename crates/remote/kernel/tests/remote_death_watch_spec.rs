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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteDeathWatchSpec.scala`
//! (3 static cases, Pekko v2.0.0) onto [`RemoteDeathWatch`] (#444).

extern crate fraktor_remote_testkit;

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, WatcherEffect},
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
type TestDeathWatch = RemoteDeathWatch<Factory, PhiAccrualFailureDetector<ManualClock>>;

fn new_death_watch() -> (TestDeathWatch, ManualClock) {
  let clock = ManualClock::new();
  let settings = PhiAccrualSettings::default()
    .with_threshold(8.0)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(100)))
    .expect("valid settings")
    .with_acceptable_heartbeat_pause(Duration::from_secs(2));
  let clock_clone = clock.clone();
  let registry = FailureDetectorRegistry::new(Box::new(move || {
    PhiAccrualFailureDetector::new(settings, clock_clone.clone()).expect("valid detector")
  }) as Factory);
  (RemoteDeathWatch::new(registry), clock)
}

#[test]
fn receive_terminated_when_system_of_deserialized_actor_ref_is_not_running() {
  let (mut dw, clock) = new_death_watch();
  let local_observer =
    RemoteActorRefId::new(Address::with_host_port("pekko", "LocalSystem", "localhost", 2551), "/user/observer1", 1);
  let dead_addr = Address::with_host_port("pekko", "OtherSystem", "localhost", 59_999);
  let deserialized_ref = RemoteActorRefId::new(dead_addr.clone(), "/user/foo/bar", 1_752_527_294);

  let effects = dw.watch(deserialized_ref.clone(), local_observer.clone());
  assert_eq!(effects, vec![WatcherEffect::SendWatch { watchee: deserialized_ref.clone() }]);

  let tick = dw.heartbeat_tick();
  assert!(tick.contains(&WatcherEffect::ScheduleExpectedFirstHeartbeat { address: dead_addr.clone() }));
  clock.advance_ms(2_000);
  assert!(dw.trigger_first_heartbeat(&dead_addr));
  clock.advance_ms(12_000);

  let events = dw.reap_unreachable();
  assert!(events.contains(&DeathWatchEvent::DetectedUnreachable { address: dead_addr.clone() }));
  assert!(events.contains(&DeathWatchEvent::QuarantineIgnoredUnknownUid { address: dead_addr }));
  assert!(events.contains(&DeathWatchEvent::Terminated {
    watcher: local_observer,
    watchee: deserialized_ref,
    existence_confirmed: false,
    address_terminated: true,
  }));
}

#[test]
fn receive_terminated_when_watched_node_is_unknown_host() {
  let (mut dw, _clock) = new_death_watch();
  let local_observer =
    RemoteActorRefId::new(Address::with_host_port("pekko", "LocalSystem", "localhost", 2551), "/user/observer2", 2);
  let unknown_addr = Address::with_host_port("pekko", "LocalSystem", "unknownhost", 7355);
  let watchee = RemoteActorRefId::new(unknown_addr.clone(), "/user/subject", 0);

  let _ = dw.watch(watchee.clone(), local_observer.clone());
  let events = dw.handle_unknown_host(&unknown_addr);
  assert_eq!(
    events,
    vec![DeathWatchEvent::Terminated {
      watcher: local_observer,
      watchee,
      existence_confirmed: false,
      address_terminated: true,
    }]
  );
}

#[test]
fn receive_actor_identity_none_when_identified_node_is_unknown_host() {
  let (mut dw, _clock) = new_death_watch();
  let unknown_addr = Address::with_host_port("pekko", "LocalSystem", "unknownhost2", 7355);
  let target = RemoteActorRefId::new(unknown_addr.clone(), "/user/subject", 0);
  let correlation_id = "pekko://LocalSystem@unknownhost2:7355/user/subject";

  dw.send_identify(&target, correlation_id);
  let events = dw.handle_unknown_host(&unknown_addr);
  assert_eq!(events, vec![DeathWatchEvent::ActorIdentity { correlation_id: correlation_id.into(), actor_ref: None }]);
}
