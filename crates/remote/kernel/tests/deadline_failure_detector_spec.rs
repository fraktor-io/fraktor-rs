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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/DeadlineFailureDetectorSpec.scala`
//! (Pekko v2.0.0) onto `DeadlineFailureDetector`.

extern crate fraktor_remote_testkit;

use std::{cell::Cell, time::Duration};

use fraktor_remote_kernel::kernel::failure_detector::{DeadlineFailureDetector, FailureDetector};
use fraktor_remote_port::RemoteClockPort;

struct FakeClock(Vec<u64>, Cell<usize>);

impl RemoteClockPort for FakeClock {
  fn now_nanos(&self) -> u64 {
    let idx = self.1.get();
    self.1.set(idx + 1);
    self.0[idx] * 1_000_000
  }
}

fn detector(acceptable_lost: Duration, intervals_ms: &[u64]) -> DeadlineFailureDetector<FakeClock> {
  let times = intervals_ms
    .iter()
    .scan(0, |s, &d| {
      *s += d;
      Some(*s)
    })
    .collect();
  DeadlineFailureDetector::new(acceptable_lost, Duration::from_secs(1), FakeClock(times, Cell::new(0))).expect("valid")
}

fn beat(fd: &mut impl FailureDetector, count: usize) {
  for _ in 0..count {
    fd.heartbeat();
  }
}

#[test]
fn mark_node_as_monitored_after_a_series_of_successful_heartbeats() {
  let mut fd = detector(Duration::from_secs(4), &[0, 1000, 100, 100]);
  assert!(!fd.is_monitoring());
  beat(&mut fd, 3);
  assert!(fd.is_monitoring() && fd.is_available());
}

#[test]
fn mark_node_as_dead_if_heartbeat_are_missed() {
  let mut fd = detector(Duration::from_secs(4), &[0, 1000, 100, 100, 7000]);
  beat(&mut fd, 3);
  assert!(fd.is_available() && !fd.is_available());
}

#[test]
fn mark_node_as_available_if_it_starts_heartbeat_again_after_being_marked_dead() {
  let mut intervals = vec![0];
  intervals.resize(1000, 1000);
  intervals.extend_from_slice(&[5 * 60 * 1000, 100, 900, 100, 7000, 100, 900, 100, 900]);
  let mut fd = detector(Duration::from_secs(4), &intervals);
  beat(&mut fd, 1000);
  for (i, expected) in [false, true, false, true, true].into_iter().enumerate() {
    if i > 0 {
      fd.heartbeat();
    }
    assert_eq!(fd.is_available(), expected);
  }
}

#[test]
fn accept_some_configured_missing_heartbeats() {
  let mut fd = detector(Duration::from_secs(4), &[0, 1000, 1000, 1000, 4000, 1000, 1000]);
  beat(&mut fd, 4);
  assert!(fd.is_available());
  fd.heartbeat();
  assert!(fd.is_available());
}

#[test]
fn fail_after_configured_acceptable_missing_heartbeats() {
  let mut fd = detector(Duration::from_secs(4), &[0, 1000, 1000, 1000, 1000, 1000, 500, 500, 5000]);
  beat(&mut fd, 6);
  assert!(fd.is_available());
  fd.heartbeat();
  assert!(!fd.is_available());
}
