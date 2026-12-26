// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/FailureDetectorRegistrySpec.scala`
//! (Pekko v2.0.0) onto `FailureDetectorRegistry` and `PhiAccrualFailureDetector`.

extern crate fraktor_remote_testkit;

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  FailureDetectorRegistry,
};
use fraktor_remote_port::RemoteClockPort;

#[derive(Clone)]
struct SharedClock(Rc<Vec<u64>>, Rc<Cell<usize>>);

impl RemoteClockPort for SharedClock {
  fn now_nanos(&self) -> u64 {
    let idx = self.1.get();
    self.1.set(idx + 1);
    self.0[idx] * 1_000_000
  }
}

type Factory = Box<dyn FnMut() -> PhiAccrualFailureDetector<SharedClock>>;
type Registry = FailureDetectorRegistry<&'static str, Factory, PhiAccrualFailureDetector<SharedClock>>;

fn registry(threshold: f64, acceptable_lost: Duration, intervals_ms: &[u64]) -> Registry {
  let settings = PhiAccrualSettings::default()
    .with_threshold(threshold)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(10)))
    .expect("valid")
    .with_acceptable_heartbeat_pause(acceptable_lost);
  let times = intervals_ms
    .iter()
    .scan(0, |s, &d| {
      *s += d;
      Some(*s)
    })
    .collect();
  let clock = SharedClock(Rc::new(times), Rc::new(Cell::new(0)));
  FailureDetectorRegistry::new(Box::new(move || {
    PhiAccrualFailureDetector::new(settings, clock.clone()).expect("valid")
  }))
}

fn beat(fd: &mut Registry, key: &'static str, count: usize) {
  for _ in 0..count {
    fd.heartbeat(key);
  }
}

#[test]
fn mark_node_as_available_after_a_series_of_successful_heartbeats() {
  let mut fd = registry(8.0, Duration::ZERO, &[0, 1000, 100, 100]);
  beat(&mut fd, "resource1", 3);
  assert!(fd.is_available(&"resource1"));
}

#[test]
fn mark_node_as_dead_if_heartbeat_are_missed() {
  let mut fd = registry(3.0, Duration::ZERO, &[0, 1000, 100, 100, 4000, 3000]);
  beat(&mut fd, "resource1", 3);
  assert!(fd.is_available(&"resource1"));
  fd.heartbeat("resource2");
  assert!(!fd.is_available(&"resource1"));
}

#[test]
fn accept_some_configured_missing_heartbeats() {
  let mut fd = registry(8.0, Duration::from_secs(3), &[0, 1000, 1000, 1000, 4000, 1000, 1000]);
  beat(&mut fd, "resource1", 4);
  assert!(fd.is_available(&"resource1"));
  fd.heartbeat("resource1");
  assert!(fd.is_available(&"resource1"));
}

#[test]
fn fail_after_configured_acceptable_missing_heartbeats() {
  let mut fd = registry(8.0, Duration::from_secs(3), &[0, 1000, 1000, 1000, 1000, 1000, 500, 500, 5000]);
  beat(&mut fd, "resource1", 6);
  assert!(fd.is_available(&"resource1"));
  fd.heartbeat("resource1");
  assert!(!fd.is_available(&"resource1"));
}

#[test]
fn mark_node_as_available_after_explicit_removal_of_connection() {
  let mut fd = registry(8.0, Duration::ZERO, &[0, 1000, 100, 100, 100]);
  beat(&mut fd, "resource1", 3);
  assert!(fd.is_available(&"resource1"));
  fd.remove(&"resource1");
  assert!(fd.is_available(&"resource1"));
}

#[test]
fn mark_node_as_available_after_explicit_removal_of_connection_and_receiving_heartbeat_again() {
  let mut fd = registry(8.0, Duration::ZERO, &[0, 1000, 100, 1100, 1100, 1100, 1100, 1100, 100]);
  assert!(!fd.is_monitoring(&"resource1"));
  beat(&mut fd, "resource1", 3);
  assert!(fd.is_available(&"resource1") && fd.is_monitoring(&"resource1"));
  fd.remove(&"resource1");
  assert!(!fd.is_monitoring(&"resource1") && fd.is_available(&"resource1"));
  beat(&mut fd, "resource1", 3);
  assert!(fd.is_available(&"resource1") && fd.is_monitoring(&"resource1"));
}
