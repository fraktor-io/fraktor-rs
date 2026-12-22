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

//! Unit tests for [`RestartWindow`](super::RestartWindow).

use core::time::Duration;

use super::RestartWindow;

// Mirrors Pekko v2.0.0 `FaultHandling.scala:548-550` (`AllForOneStrategy.retriesWindow`)
// and `:660-663` (`OneForOneStrategy.retriesWindow`):
// `withinTimeRangeOption(withinTimeRange).map(d => math.min(Int.MaxValue.toLong, d.toMillis).toInt)`.
const PEKKO_MAX_WINDOW_MILLIS: u64 = i32::MAX as u64;
const THIRTY_DAYS: Duration = Duration::from_secs(30 * 24 * 60 * 60);

#[test]
fn submillisecond_window_truncates_to_zero() {
  assert_eq!(RestartWindow::Within(Duration::from_nanos(999)).duration(), Some(Duration::ZERO));
}

#[test]
fn fractional_microsecond_window_truncates_to_whole_milliseconds() {
  assert_eq!(RestartWindow::Within(Duration::from_micros(1_500)).duration(), Some(Duration::from_millis(1)));
}

#[test]
fn one_millisecond_plus_one_nanosecond_truncates_to_one_millisecond() {
  let window = Duration::from_millis(1) + Duration::from_nanos(1);
  assert_eq!(RestartWindow::Within(window).duration(), Some(Duration::from_millis(1)));
}

#[test]
fn int_max_millis_plus_submillisecond_truncates_to_int_max_millis() {
  let window = Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS) + Duration::from_nanos(999_999);
  assert_eq!(RestartWindow::Within(window).duration(), Some(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS)));
}

#[test]
fn int_max_millis_plus_one_millisecond_caps_at_int_max_millis() {
  let window = Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS + 1);
  assert_eq!(RestartWindow::Within(window).duration(), Some(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS)));
}

#[test]
fn thirty_day_window_caps_at_int_max_millis() {
  assert_eq!(RestartWindow::Within(THIRTY_DAYS).duration(), Some(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS)));
}

#[test]
fn duration_max_caps_at_int_max_millis() {
  assert_eq!(RestartWindow::Within(Duration::MAX).duration(), Some(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS)));
}

#[test]
fn unbounded_window_returns_none() {
  assert_eq!(RestartWindow::Unbounded.duration(), None);
}

#[test]
fn zero_window_returns_some_zero() {
  assert_eq!(RestartWindow::Within(Duration::ZERO).duration(), Some(Duration::ZERO));
}

#[test]
fn exact_millisecond_window_is_preserved() {
  assert_eq!(RestartWindow::Within(Duration::from_millis(500)).duration(), Some(Duration::from_millis(500)));
}

#[test]
fn exact_int_max_millis_window_is_preserved() {
  assert_eq!(
    RestartWindow::Within(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS)).duration(),
    Some(Duration::from_millis(PEKKO_MAX_WINDOW_MILLIS))
  );
}
