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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/AccrualFailureDetectorSpec.scala`
//! (Pekko v2.0.0) onto `PhiAccrualFailureDetector` and `HeartbeatHistory`.

extern crate fraktor_remote_testkit;

use std::{cell::Cell, time::Duration};

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{HeartbeatHistory, PhiAccrualFailureDetector, PhiAccrualSettings},
  FailureDetector,
};
use fraktor_remote_port::RemoteClockPort;

struct FakeClock(Vec<u64>, Cell<usize>);

impl RemoteClockPort for FakeClock {
  fn now_nanos(&self) -> u64 {
    let idx = self.1.get();
    self.1.set(idx + 1);
    self.0[idx.min(self.0.len() - 1)] * 1_000_000
  }
}

fn phi(time_diff_ms: i64, mean_ms: f64, std_dev_ms: f64) -> f64 {
  PhiAccrualFailureDetector::<FakeClock>::phi_for(time_diff_ms, mean_ms, std_dev_ms)
}

fn cdf(phi_value: f64) -> f64 {
  1.0 - 10.0_f64.powf(-phi_value)
}

fn approx(actual: f64, expected: f64, tol: f64) {
  assert!((actual - expected).abs() <= tol, "expected {expected} +- {tol}, got {actual}");
}

fn detector(settings: PhiAccrualSettings, intervals: &[u64]) -> PhiAccrualFailureDetector<FakeClock> {
  let times = intervals
    .iter()
    .scan(0, |s, &d| {
      *s += d;
      Some(*s)
    })
    .collect();
  PhiAccrualFailureDetector::new(settings, FakeClock(times, Cell::new(0))).expect("valid")
}

fn beat(fd: &mut impl FailureDetector, count: usize) {
  for _ in 0..count {
    fd.heartbeat();
  }
}

#[test]
fn use_good_enough_cumulative_distribution_function() {
  let points = [
    (0, 0.5, 0.001),
    (6, 0.7257, 0.001),
    (15, 0.9332, 0.001),
    (20, 0.97725, 0.001),
    (25, 0.99379, 0.001),
    (35, 0.99977, 0.001),
    (40, 0.99997, 0.0001),
  ];
  for (dt, expected, tol) in points {
    approx(cdf(phi(dt, 0.0, 10.0)), expected, tol);
  }
  for x in 0..40 {
    assert!(phi(x, 0.0, 10.0) < phi(x + 1, 0.0, 10.0));
  }
  approx(cdf(phi(22, 20.0, 3.0)), 0.7475, 0.001);
}

#[test]
fn handle_outliers_without_losing_precision_or_hitting_exceptions() {
  approx(phi(10, 0.0, 1.0), 38.0, 1.0);
  assert_eq!(phi(-25, 0.0, 1.0), 0.0);
}

#[test]
fn return_realistic_phi_values() {
  for (dt, expected) in [(0, 0.0), (500, 0.1), (1000, 0.3), (1200, 1.6), (1400, 4.7), (1600, 10.8), (1700, 15.3)] {
    approx(phi(dt, 1000.0, 100.0), expected, 0.1);
  }
  assert!(phi(1100, 1000.0, 500.0) < phi(1100, 1000.0, 100.0));
}

#[test]
fn return_phi_value_of_zero_on_startup_when_no_heartbeats() {
  let fd = detector(PhiAccrualSettings::default(), &[0]);
  assert_eq!((fd.phi(), fd.phi()), (0.0, 0.0));
}

#[test]
fn return_phi_based_on_guess_when_only_one_heartbeat() {
  let mut fd = detector(PhiAccrualSettings::default(), &[0, 1000, 1000, 1000, 1000]);
  fd.heartbeat();
  approx(fd.phi(), 0.3, 0.2);
  approx(fd.phi(), 4.5, 0.3);
  assert!(fd.phi() > 15.0);
}

#[test]
fn return_phi_value_using_first_interval_after_second_heartbeat() {
  let mut fd = detector(PhiAccrualSettings::default(), &[0, 100, 100, 100]);
  fd.heartbeat();
  assert!(fd.phi() > 0.0);
  fd.heartbeat();
  assert!(fd.phi() > 0.0);
}

#[test]
fn mark_node_as_monitored_after_a_series_of_successful_heartbeats() {
  let mut fd = detector(PhiAccrualSettings::default(), &[0, 1000, 100, 100]);
  assert!(!fd.is_monitoring());
  beat(&mut fd, 3);
  assert!(fd.is_monitoring() && fd.is_available());
}

#[test]
fn mark_node_as_dead_if_heartbeat_are_missed() {
  let mut fd = detector(PhiAccrualSettings::default().with_threshold(3.0).expect("valid"), &[0, 1000, 100, 100, 7000]);
  beat(&mut fd, 3);
  assert!(fd.is_available() && !fd.is_available());
}

#[test]
fn mark_node_as_available_if_it_starts_heartbeat_again_after_being_marked_dead() {
  let mut intervals = vec![0];
  intervals.resize(1000, 1000);
  intervals.extend_from_slice(&[5 * 60 * 1000, 100, 900, 100, 7000, 100, 900, 100, 900]);
  let mut fd = detector(pause_settings(3), &intervals);
  beat(&mut fd, 1000);
  for (i, expected) in [false, true, false, true, true].into_iter().enumerate() {
    if i > 0 {
      fd.heartbeat();
    }
    assert_eq!(fd.is_available(), expected);
  }
}

fn pause_settings(secs: u64) -> PhiAccrualSettings {
  PhiAccrualSettings::default().with_acceptable_heartbeat_pause(Duration::from_secs(secs))
}

#[test]
fn accept_some_configured_missing_heartbeats() {
  let mut fd = detector(pause_settings(3), &[0, 1000, 1000, 1000, 4000, 1000, 1000]);
  beat(&mut fd, 4);
  assert!(fd.is_available());
  fd.heartbeat();
  assert!(fd.is_available());
}

#[test]
fn fail_after_configured_acceptable_missing_heartbeats() {
  let mut fd = detector(pause_settings(3), &[0, 1000, 1000, 1000, 1000, 1000, 500, 500, 5000]);
  beat(&mut fd, 6);
  assert!(fd.is_available());
  fd.heartbeat();
  assert!(!fd.is_available());
}

#[test]
fn use_max_sample_size_heartbeats() {
  let mut fd = detector(
    PhiAccrualSettings::default().with_max_sample_size(3).expect("valid"),
    &[0, 100, 100, 100, 100, 600, 500, 500, 500, 500, 500],
  );
  beat(&mut fd, 4);
  let phi1 = fd.phi();
  beat(&mut fd, 4);
  approx(fd.phi(), phi1, 0.001);
}

#[test]
fn calculate_correct_mean_and_variance() {
  let mut stats = HeartbeatHistory::new(20).expect("valid");
  [100, 200, 125, 340, 130].into_iter().for_each(|sample| stats.push(sample));
  approx(stats.mean(), 179.0, 0.00001);
  approx(stats.variance(), 7584.0, 0.00001);
}

#[test]
fn have_zero_variance_for_one_sample() {
  let mut stats = HeartbeatHistory::new(600).expect("valid");
  stats.push(1000);
  approx(stats.variance(), 0.0, 0.00001);
}

#[test]
fn be_capped_by_the_specified_max_sample_size() {
  let mut history = HeartbeatHistory::new(3).expect("valid");
  [100, 110, 90].into_iter().for_each(|sample| history.push(sample));
  approx(history.mean(), 100.0, 0.00001);
  approx(history.variance(), 66.6666667, 0.00001);
  history.push(140);
  approx(history.mean(), 113.333333, 0.00001);
  approx(history.variance(), 422.222222, 0.00001);
  history.push(80);
  approx(history.mean(), 103.333333, 0.00001);
  approx(history.variance(), 688.88888889, 0.00001);
}
