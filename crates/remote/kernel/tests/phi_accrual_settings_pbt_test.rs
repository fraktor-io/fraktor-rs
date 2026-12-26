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

//! Property tests for the `PhiAccrualSettings` builders: each reject branch returns its exact
//! `FailureDetectorError`, accepted values are kept, the last write wins, and builders commute.

extern crate fraktor_remote_testkit;

use core::time::Duration;

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::PhiAccrualSettings, FailureDetectorError,
};

const THRESHOLDS: [f64; 9] = [f64::NAN, f64::NEG_INFINITY, -1.0, -0.0, 0.0, f64::MIN_POSITIVE, 0.5, 8.0, f64::INFINITY];
const SIZES: [usize; 5] = [0, 1, 2, 1000, usize::MAX];
const DURATIONS: [Duration; 5] =
  [Duration::ZERO, Duration::from_nanos(1), Duration::from_micros(500), Duration::from_secs(1), Duration::MAX];

type Builder = fn(PhiAccrualSettings, usize) -> Result<PhiAccrualSettings, FailureDetectorError>;

/// A builder's name, the builder, its input count, and the error expected for input `i`, if any.
type Case = (&'static str, Builder, usize, fn(usize) -> Option<FailureDetectorError>);

fn threshold(settings: PhiAccrualSettings, i: usize) -> Result<PhiAccrualSettings, FailureDetectorError> {
  settings.with_threshold(THRESHOLDS[i])
}

fn max_sample_size(settings: PhiAccrualSettings, i: usize) -> Result<PhiAccrualSettings, FailureDetectorError> {
  settings.with_max_sample_size(SIZES[i])
}

fn min_std_deviation(settings: PhiAccrualSettings, i: usize) -> Result<PhiAccrualSettings, FailureDetectorError> {
  settings.with_min_std_deviation(DURATIONS[i])
}

fn first_estimate(settings: PhiAccrualSettings, i: usize) -> Result<PhiAccrualSettings, FailureDetectorError> {
  settings.with_first_heartbeat_estimate(DURATIONS[i])
}

fn builders() -> [Case; 5] {
  [
    ("with_threshold", threshold, THRESHOLDS.len(), |i| {
      let value = THRESHOLDS[i];
      (value.is_nan() || value <= 0.0).then_some(FailureDetectorError::NonPositiveThreshold)
    }),
    ("with_max_sample_size", max_sample_size, SIZES.len(), |i| {
      (SIZES[i] == 0).then_some(FailureDetectorError::ZeroMaxSampleSize)
    }),
    ("with_min_std_deviation", min_std_deviation, DURATIONS.len(), |i| {
      DURATIONS[i].is_zero().then_some(FailureDetectorError::NonPositiveMinStdDeviation)
    }),
    (
      "with_acceptable_heartbeat_pause",
      |settings, i| Ok(settings.with_acceptable_heartbeat_pause(DURATIONS[i])),
      DURATIONS.len(),
      |_| None,
    ),
    ("with_first_heartbeat_estimate", first_estimate, DURATIONS.len(), |i| {
      DURATIONS[i].is_zero().then_some(FailureDetectorError::NonPositiveFirstHeartbeatEstimate)
    }),
  ]
}

#[test]
fn each_builder_rejects_exactly_its_invalid_values_with_its_error() {
  for (name, build, count, expected) in builders() {
    for i in 0..count {
      match (build(PhiAccrualSettings::default(), i), expected(i)) {
        | (Err(actual), Some(error)) => assert_eq!(actual, error, "{name} input {i}"),
        | (Ok(_), None) => {},
        | (actual, error) => panic!("{name} input {i}: got {actual:?}, expected error {error:?}"),
      }
    }
  }
}

#[test]
fn a_rejected_value_leaves_no_partial_update_and_the_last_accepted_write_wins() {
  for (name, build, count, expected) in builders() {
    for first in (0..count).filter(|i| expected(*i).is_none()) {
      let base = build(PhiAccrualSettings::default(), first).expect("accepted");
      for second in 0..count {
        match build(base, second) {
          | Ok(updated) => {
            assert_eq!(
              updated,
              build(PhiAccrualSettings::default(), second).expect("accepted"),
              "{name} {first}->{second}"
            );
            assert_eq!(updated == base, first == second, "{name} keeps exactly the last value ({first}->{second})");
          },
          | Err(error) => assert_eq!(Some(error), expected(second), "{name} {first}->{second}"),
        }
      }
    }
  }
}

#[test]
fn builders_of_different_fields_commute() {
  let all = builders();
  for (a, (name_a, build_a, count_a, expected_a)) in all.iter().enumerate() {
    for (name_b, build_b, count_b, expected_b) in all.iter().skip(a + 1) {
      for i in (0..*count_a).filter(|i| expected_a(*i).is_none()) {
        for j in (0..*count_b).filter(|j| expected_b(*j).is_none()) {
          let ab = build_b(build_a(PhiAccrualSettings::default(), i).expect("accepted"), j).expect("accepted");
          let ba = build_a(build_b(PhiAccrualSettings::default(), j).expect("accepted"), i).expect("accepted");
          assert_eq!(ab, ba, "{name_a}({i}) and {name_b}({j}) commute");
        }
      }
    }
  }
}
