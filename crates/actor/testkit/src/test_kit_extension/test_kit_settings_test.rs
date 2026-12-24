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

use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;

use super::TestKitSettings;
use crate::test_kit_extension::TestTimeFactor;

fn settings() -> TestKitSettings {
  TestKitSettings::from_system(&ActorSystem::new("TestKitSettingsSpec", Arc::new(ChannelBoundary::new())))
}

#[test]
fn default_timeout_is_five_seconds() {
  assert_eq!(settings().default_timeout(), Timeout::new(Duration::from_secs(5)));
}

#[test]
fn single_expect_default_timeout_is_three_seconds() {
  assert_eq!(settings().single_expect_default_timeout(), Duration::from_secs(3));
}

#[test]
fn expect_no_message_default_timeout_is_hundred_milliseconds() {
  assert_eq!(settings().expect_no_message_default_timeout(), Duration::from_millis(100));
}

#[test]
fn test_event_filter_leeway_is_three_seconds() {
  assert_eq!(settings().test_event_filter_leeway(), Duration::from_secs(3));
}

#[test]
fn the_reference_time_factor_is_one() {
  assert_eq!(TestKitSettings::with_time_factor(TestTimeFactor::default()).test_time_factor(), 1.0);
}

#[test]
fn from_system_takes_the_time_factor_from_the_environment() {
  assert_eq!(settings().test_time_factor(), TestTimeFactor::from_env().value());
}

#[test]
fn an_unset_time_factor_variable_gives_one() {
  assert_eq!(TestTimeFactor::from_env_value(None), TestTimeFactor::new(1.0));
}

#[test]
fn a_time_factor_variable_that_is_not_a_finite_positive_number_panics() {
  for text in ["", "three", "0", "-0", "-2", "NaN", "inf", "-inf", "infinity", "-infinity", "1.5x"] {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      let _ = TestTimeFactor::from_env_value(Some(text));
    }));
    assert!(outcome.is_err(), "a time factor env value of {text:?} must be rejected");
  }
}

#[test]
fn a_time_factor_variable_below_one_is_accepted_as_is() {
  for (text, expected) in [("0.001", 0.001), ("0.01", 0.01), ("0.5", 0.5), ("0.999", 0.999), (" 0.25 ", 0.25)] {
    assert_eq!(TestTimeFactor::from_env_value(Some(text)), TestTimeFactor::new(expected), "{text:?}");
  }
}

#[test]
fn a_time_factor_variable_of_at_least_one_is_the_factor() {
  assert_eq!(TestTimeFactor::from_env_value(Some("1")), TestTimeFactor::new(1.0));
  assert_eq!(TestTimeFactor::from_env_value(Some(" 2.5 ")), TestTimeFactor::new(2.5));
  assert_eq!(TestTimeFactor::from_env_value(Some("3")), TestTimeFactor::new(3.0));
}

#[test]
fn default_timeout_differs_from_the_other_timeouts() {
  let settings = settings();

  assert_ne!(settings.default_timeout().duration(), settings.single_expect_default_timeout());
  assert_ne!(settings.default_timeout().duration(), settings.expect_no_message_default_timeout());
  assert_ne!(settings.default_timeout().duration(), settings.test_event_filter_leeway());
}

#[test]
fn dilated_scales_a_duration_by_the_time_factor() {
  let settings = TestKitSettings::with_time_factor(TestTimeFactor::new(3.0));

  assert_eq!(settings.dilated(Duration::from_secs(3)), Duration::from_secs(9));
}

#[test]
fn standalone_waits_use_the_same_factor_as_system_settings() {
  let factor = TestTimeFactor::from_env();
  let settings = settings();

  for millis in [0, 1, 50, 1000] {
    let duration = Duration::from_millis(millis);
    assert_eq!(factor.dilated(duration), settings.dilated(duration));
  }
}

#[test]
fn standalone_dilation_preserves_whole_and_half_milliseconds() {
  for half_units in [1_u32, 2, 3, 4, 6] {
    let factor = TestTimeFactor::new(f64::from(half_units) / 2.0);
    for millis in 0..=100 {
      let expected = Duration::from_micros(millis * u64::from(half_units) * 500);
      assert_eq!(factor.dilated(Duration::from_millis(millis)), expected);
    }
  }
}

#[test]
fn dilated_saturates_to_duration_max_on_overflow() {
  assert_eq!(TestTimeFactor::new(1e300).dilated(Duration::from_secs(1)), Duration::MAX);
  assert_eq!(TestTimeFactor::new(f64::MAX).dilated(Duration::from_nanos(1)), Duration::MAX);
  assert_eq!(TestTimeFactor::new(2.0).dilated(Duration::MAX), Duration::MAX);
  assert_eq!(TestTimeFactor::new(1.0).dilated(Duration::MAX), Duration::MAX);
  assert_eq!(TestTimeFactor::new(1e300).dilated(Duration::ZERO), Duration::ZERO);
  assert_eq!(TestTimeFactor::new(f64::MIN_POSITIVE).dilated(Duration::from_secs(1)), Duration::ZERO);

  let settings = TestKitSettings::with_time_factor(TestTimeFactor::new(1e300));
  assert_eq!(settings.dilated(Duration::from_secs(1)), Duration::MAX);
}
