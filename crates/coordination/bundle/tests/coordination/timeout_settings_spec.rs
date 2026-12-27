// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0:
//! `coordination/src/test/scala/org/apache/pekko/coordination/lease/TimeoutSettingsSpec.scala`

use std::time::Duration;

use fraktor_coordination::lease::{
  config::{HeartbeatInterval, LeaseConfig},
  TimeoutSettings, TimeoutSettingsError,
};

const fn seconds(seconds: u64) -> Duration {
  Duration::from_secs(seconds)
}

fn conf(timeout: Duration, interval: HeartbeatInterval) -> Result<TimeoutSettings, TimeoutSettingsError> {
  let config = LeaseConfig::new()
    .with_heartbeat_timeout(timeout)
    .with_heartbeat_interval(interval)
    .with_lease_operation_timeout(seconds(5));
  TimeoutSettings::from_config(&config)
}

// TimeoutSettings: default heartbeat-interval to heartbeat-timeout / 10
#[test]
fn defaults_heartbeat_interval_to_heartbeat_timeout_divided_by_10() {
  let settings = conf(seconds(100), HeartbeatInterval::FromTimeout).expect("valid settings");
  assert_eq!(settings.heartbeat_interval(), seconds(10));
}

// TimeoutSettings: have a min of 5s for heartbeat-interval
#[test]
fn has_a_min_of_5s_for_heartbeat_interval() {
  let settings = conf(seconds(40), HeartbeatInterval::FromTimeout).expect("valid settings");
  assert_eq!(settings.heartbeat_interval(), seconds(5));
}

// TimeoutSettings: allow overriding of heartbeat-interval
#[test]
fn allows_overriding_of_heartbeat_interval() {
  let settings = conf(seconds(100), HeartbeatInterval::Every(seconds(20))).expect("valid settings");
  assert_eq!(settings.heartbeat_interval(), seconds(20));
}

// TimeoutSettings: not allow interval to be greater or equal to half the interval
#[test]
fn does_not_allow_interval_to_be_greater_or_equal_to_half_the_interval() {
  let error = conf(seconds(100), HeartbeatInterval::Every(seconds(50))).expect_err("half the timeout is too long");
  assert_eq!(error.to_string(), "requirement failed: heartbeat-interval must be less than half heartbeat-timeout");
}

// Rust-specific: a key that is missing without a fallback is an error, as `Config.getDuration`
// throws.
#[test]
fn names_the_key_that_is_missing() {
  let missing = |config: &LeaseConfig| TimeoutSettings::from_config(config).map(|_| ());
  let config = LeaseConfig::new();
  assert_eq!(missing(&config), Err(TimeoutSettingsError::Missing { key: "heartbeat-timeout" }));
  let config = config.with_heartbeat_timeout(seconds(100));
  assert_eq!(missing(&config), Err(TimeoutSettingsError::Missing { key: "heartbeat-interval" }));
  let config = config.with_heartbeat_interval(HeartbeatInterval::FromTimeout);
  assert_eq!(missing(&config), Err(TimeoutSettingsError::Missing { key: "lease-operation-timeout" }));
}

// Rust-specific: the longest `Duration` neither panics nor loses digits.
#[test]
fn derives_the_interval_of_the_longest_timeout() {
  let settings = conf(Duration::MAX, HeartbeatInterval::FromTimeout).expect("valid settings");
  assert_eq!(settings.heartbeat_interval(), Duration::MAX / 10);
}

// `TimeoutSettings.scala:58-91`: the copies do not compare the interval with the timeout.
#[test]
fn copies_are_not_checked_again() {
  let settings = conf(seconds(100), HeartbeatInterval::FromTimeout).expect("valid settings");
  let copy = settings.with_heartbeat_interval(seconds(90)).with_heartbeat_timeout(seconds(10));
  assert_eq!(copy, TimeoutSettings::new(seconds(90), seconds(10), seconds(5)));
}
