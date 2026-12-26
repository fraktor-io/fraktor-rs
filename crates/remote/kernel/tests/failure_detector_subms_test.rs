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

//! Regression tests for sub-millisecond durations in `DeadlineFailureDetector` and
//! `PhiAccrualFailureDetector` (#301).

extern crate fraktor_remote_testkit;

use std::{cell::Cell, f64::consts::LOG10_2, time::Duration};

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  DeadlineFailureDetector, FailureDetector, FailureDetectorError,
};
use fraktor_remote_port::RemoteClockPort;

struct FakeNanosClock(Vec<u64>, Cell<usize>);

impl RemoteClockPort for FakeNanosClock {
  fn now_nanos(&self) -> u64 {
    let idx = self.1.get();
    self.1.set(idx + 1);
    self.0[idx.min(self.0.len() - 1)]
  }
}

fn phi_detector(settings: PhiAccrualSettings, intervals_ms: &[u64]) -> PhiAccrualFailureDetector<FakeNanosClock> {
  let times = intervals_ms
    .iter()
    .scan(0_u64, |acc, &delta| {
      *acc += delta * 1_000_000;
      Some(*acc)
    })
    .collect();
  PhiAccrualFailureDetector::new(settings, FakeNanosClock(times, Cell::new(0))).expect("valid")
}

#[test]
fn deadline_sub_millisecond_interval_and_pause_do_not_truncate_to_zero() {
  let clock = FakeNanosClock(vec![0, 0, 999_999, 1_000_000], Cell::new(0));
  let mut fd =
    DeadlineFailureDetector::new(Duration::from_micros(500), Duration::from_micros(500), clock).expect("valid");
  fd.heartbeat();
  assert!(fd.is_available());
  assert!(fd.is_available());
  assert!(!fd.is_available());
}

#[test]
fn deadline_sub_millisecond_interval_with_zero_pause_preserves_deadline() {
  let clock = FakeNanosClock(vec![0, 499_999, 500_000], Cell::new(0));
  let mut fd = DeadlineFailureDetector::new(Duration::ZERO, Duration::from_micros(500), clock).expect("valid");
  fd.heartbeat();
  assert!(fd.is_available());
  assert!(!fd.is_available());
  assert!(matches!(
    DeadlineFailureDetector::new(Duration::ZERO, Duration::ZERO, FakeNanosClock(vec![0], Cell::new(0))),
    Err(FailureDetectorError::NonPositiveHeartbeatInterval)
  ));
}

#[test]
fn phi_sub_millisecond_min_std_deviation_does_not_produce_nan_on_zero_variance() {
  let settings = PhiAccrualSettings::default()
    .with_max_sample_size(2)
    .and_then(|s| s.with_min_std_deviation(Duration::from_micros(500)))
    .expect("valid");
  let mut fd = phi_detector(settings, &[0, 1000, 1000, 1000, 0]);
  for _ in 0..3 {
    fd.heartbeat();
  }
  let phi_value = fd.phi();
  assert!(phi_value.is_finite(), "expected finite phi with sub-ms min_std_deviation, got {phi_value}");
  assert!((phi_value - LOG10_2).abs() <= 0.01, "expected {LOG10_2} +- 0.01, got {phi_value}");
  assert!(fd.is_available());
}

#[test]
fn phi_sub_millisecond_first_heartbeat_estimate_and_pause_do_not_truncate_to_zero() {
  let base_settings = PhiAccrualSettings::default()
    .with_min_std_deviation(Duration::from_micros(500))
    .and_then(|s| s.with_first_heartbeat_estimate(Duration::from_micros(500)))
    .expect("valid");
  let mut fd_zero_pause = phi_detector(base_settings, &[0, 1, 0]);
  let mut fd_subms_pause =
    phi_detector(base_settings.with_acceptable_heartbeat_pause(Duration::from_micros(500)), &[0, 1, 0]);
  assert!(fd_zero_pause.history().mean() >= 1.0);
  fd_zero_pause.heartbeat();
  fd_subms_pause.heartbeat();
  let phi_zero = fd_zero_pause.phi();
  let phi_subms = fd_subms_pause.phi();
  assert!(phi_zero.is_finite() && phi_subms.is_finite());
  assert!(phi_subms < phi_zero, "expected 500us pause to lower phi: {phi_subms} vs {phi_zero}");
  assert!(fd_subms_pause.is_available());
}
