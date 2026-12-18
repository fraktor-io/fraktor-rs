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

//! Stopped and publishing guards of the sans-IO `RemoteWatcher` (#444).

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  failure_detector::{FailureDetectorRegistry, PhiAccrualFailureDetector, PhiAccrualSettings},
  remote_watcher::{RemoteActorRefId, RemoteWatcher},
};
use fraktor_remote_port::RemoteClockPort;

#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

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
