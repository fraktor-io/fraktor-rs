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

use core::time::Duration;

use super::SchedulerSettings;

#[test]
fn defaults_expose_pekko_wheel_and_shutdown_values() {
  assert_eq!(SchedulerSettings::DEFAULT_TICKS_PER_WHEEL, 512);
  assert_eq!(SchedulerSettings::DEFAULT_SHUTDOWN_TIMEOUT, Duration::from_secs(5));

  let settings = SchedulerSettings::defaults();
  assert_eq!(settings.tick_duration(), SchedulerSettings::DEFAULT_TICK_DURATION);
  assert_eq!(settings.ticks_per_wheel(), 512);
  assert_eq!(settings.shutdown_timeout(), Duration::from_secs(5));
}

#[test]
fn builders_update_wheel_and_shutdown_preserving_copy_and_eq() {
  let base = SchedulerSettings::new(Duration::from_millis(20));
  let custom = base.with_ticks_per_wheel(1024).with_shutdown_timeout(Duration::from_secs(10));
  let copied = custom;

  assert_eq!(copied.tick_duration(), Duration::from_millis(20));
  assert_eq!(copied.ticks_per_wheel(), 1024);
  assert_eq!(copied.shutdown_timeout(), Duration::from_secs(10));
  assert_eq!(custom, copied);
  assert_ne!(base, custom);
  assert_ne!(base.with_ticks_per_wheel(1024), custom);
}

#[test]
#[should_panic(expected = "ticks-per-wheel must be a power of 2")]
fn with_ticks_per_wheel_rejects_zero() {
  let _ = SchedulerSettings::defaults().with_ticks_per_wheel(0);
}

#[test]
#[should_panic(expected = "ticks-per-wheel must be a power of 2")]
fn with_ticks_per_wheel_rejects_non_power_of_two() {
  let _ = SchedulerSettings::defaults().with_ticks_per_wheel(3);
}

#[test]
fn verified_accepts_max_i64_nanos_tick_duration() {
  let max_tick = Duration::from_nanos(i64::MAX as u64);
  let (settings, tick_nanos, warning) = SchedulerSettings::new(max_tick).verified();
  assert_eq!(settings.tick_duration(), max_tick);
  assert_eq!(tick_nanos, i64::MAX);
  assert_eq!(warning, None);
}

#[test]
#[should_panic(expected = "requirement failed: pekko.scheduler.tick-duration must fit in i64 nanoseconds")]
fn verified_rejects_tick_duration_exceeding_i64_nanos() {
  let overflow_tick = Duration::from_nanos(i64::MAX as u64 + 1);
  let _ = SchedulerSettings::new(overflow_tick).verified();
}
