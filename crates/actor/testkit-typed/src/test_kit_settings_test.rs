// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`TestKitSettings`](super::TestKitSettings).

use std::time::Duration;

use super::{TestKitSettings, TIME_FACTOR_ENV};

use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};

#[test]
fn new_takes_the_time_factor_from_the_environment() {
  let expected = TestKitSettings::time_factor_from_env_value(env::var(TIME_FACTOR_ENV).ok().as_deref());

  assert_eq!(TestKitSettings::new().time_factor(), expected);
}

#[test]
fn an_unset_time_factor_variable_gives_one() {
  assert_eq!(TestKitSettings::time_factor_from_env_value(None), 1.0);
}

#[test]
fn a_time_factor_variable_that_is_not_a_finite_positive_number_panics() {
  for text in ["", "three", "0", "-0", "-2", "NaN", "inf", "-inf", "infinity", "-infinity", "1.5x"] {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      let _ = TestKitSettings::time_factor_from_env_value(Some(text));
    }));
    assert!(outcome.is_err(), "a time factor env value of {text:?} must be rejected");
  }
}

#[test]
fn a_time_factor_variable_below_one_is_accepted_as_is() {
  for (text, expected) in [("0.001", 0.001), ("0.01", 0.01), ("0.5", 0.5), ("0.999", 0.999), (" 0.25 ", 0.25)] {
    assert_eq!(TestKitSettings::time_factor_from_env_value(Some(text)), expected, "{text:?}");
  }
}

#[test]
fn a_time_factor_variable_of_at_least_one_is_the_factor() {
  assert_eq!(TestKitSettings::time_factor_from_env_value(Some("1")), 1.0);
  assert_eq!(TestKitSettings::time_factor_from_env_value(Some(" 2.5 ")), 2.5);
  assert_eq!(TestKitSettings::time_factor_from_env_value(Some("3")), 3.0);
}

#[test]
fn with_time_factor_rejects_non_positive_or_non_finite_values() {
  for factor in [0.0_f64, -0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      let _ = TestKitSettings::with_time_factor(factor);
    }));
    assert!(outcome.is_err(), "a time factor of {factor} must be rejected");
  }
}

#[test]
fn with_time_factor_accepts_positive_values_below_one() {
  let settings = TestKitSettings::with_time_factor(0.5);
  assert_eq!(settings.time_factor(), 0.5);
  assert_eq!(settings.dilated(Duration::from_millis(100)), Duration::from_millis(50));
}

#[test]
fn every_default_timeout_is_dilated_by_the_time_factor() {
  let settings = TestKitSettings::with_time_factor(3.0);

  assert_eq!(settings.single_expect_default_timeout(), Duration::from_secs(9));
  assert_eq!(settings.expect_no_message_default_timeout(), Duration::from_millis(300));
  assert_eq!(settings.default_timeout(), Duration::from_secs(15));
  assert_eq!(settings.filter_leeway(), Duration::from_secs(9));
  assert_eq!(settings.default_actor_system_shutdown_timeout(), Duration::from_secs(30));
}

#[test]
fn dilated_saturates_to_duration_max_on_overflow() {
  let huge = TestKitSettings::with_time_factor(1e300);
  assert_eq!(huge.dilated(Duration::from_secs(1)), Duration::MAX);
  assert_eq!(huge.dilated(Duration::ZERO), Duration::ZERO);
  assert_eq!(huge.single_expect_default_timeout(), Duration::MAX);
  assert_eq!(huge.default_timeout(), Duration::MAX);

  assert_eq!(TestKitSettings::with_time_factor(f64::MAX).dilated(Duration::from_nanos(1)), Duration::MAX);
  assert_eq!(TestKitSettings::with_time_factor(2.0).dilated(Duration::MAX), Duration::MAX);
  assert_eq!(TestKitSettings::with_time_factor(1.0).dilated(Duration::MAX), Duration::MAX);
  assert_eq!(TestKitSettings::with_time_factor(f64::MIN_POSITIVE).dilated(Duration::from_secs(1)), Duration::ZERO);
}

#[test]
fn custom_settings_are_preserved_and_dilated() {
  let settings = TestKitSettings::with_time_factor(2.0)
    .with_single_expect_default_timeout(Duration::from_secs(4))
    .with_expect_no_message_default_timeout(Duration::from_millis(250))
    .with_default_timeout(Duration::from_secs(6))
    .with_default_actor_system_shutdown_timeout(Duration::from_secs(12))
    .with_throw_on_shutdown_timeout(false)
    .with_filter_leeway(Duration::from_secs(7));

  assert_eq!(settings.single_expect_default_timeout(), Duration::from_secs(8));
  assert_eq!(settings.expect_no_message_default_timeout(), Duration::from_millis(500));
  assert_eq!(settings.default_timeout(), Duration::from_secs(12));
  assert_eq!(settings.default_actor_system_shutdown_timeout(), Duration::from_secs(24));
  assert!(!settings.throw_on_shutdown_timeout());
  assert_eq!(settings.filter_leeway(), Duration::from_secs(14));
}
