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

//! Property tests of `IdleTimeoutStage::check_interval` against Pekko v2.0.0
//! `Timers.timeoutCheckInterval` (#1272).

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_kernel::kernel::async_time::timers::IdleTimeoutStage;

const ONE_SECOND_NANOS: u64 = 1_000_000_000;
const MIN_NANOS: u64 = 100_000_000;
const TWO_HUNDRED_MILLIS_NANOS: u64 = 200_000_000;
const EIGHT_HUNDRED_MILLIS_NANOS: u64 = 800_000_000;
const SEVEN_DAYS_NANOS: u64 = 7 * 24 * 60 * 60 * ONE_SECOND_NANOS;
const CASES_PER_REGIME: usize = 500;

struct SplitMix64(u64);

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn in_range_inclusive(&mut self, low: u64, high: u64) -> u64 {
    low + self.next_u64() % (high - low + 1)
  }
}

/// Reference model of Apache Pekko v2.0.0 `Timers.timeoutCheckInterval`:
/// `if (timeout > 1.second) 1.second else (timeout / 8).max(100.millis).min(timeout / 2)`.
fn pekko_timeout_check_interval(timeout: Duration) -> Duration {
  let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
  if nanos > ONE_SECOND_NANOS {
    Duration::from_nanos(ONE_SECOND_NANOS)
  } else {
    Duration::from_nanos((nanos / 8).max(MIN_NANOS).min(nanos / 2))
  }
}

fn sample_positive_timeouts() -> Vec<Duration> {
  let mut timeouts = vec![
    Duration::from_nanos(1),
    Duration::from_nanos(2),
    Duration::from_nanos(3),
    Duration::from_nanos(TWO_HUNDRED_MILLIS_NANOS - 1),
    Duration::from_nanos(TWO_HUNDRED_MILLIS_NANOS),
    Duration::from_nanos(TWO_HUNDRED_MILLIS_NANOS + 1),
    Duration::from_nanos(EIGHT_HUNDRED_MILLIS_NANOS - 1),
    Duration::from_nanos(EIGHT_HUNDRED_MILLIS_NANOS),
    Duration::from_nanos(EIGHT_HUNDRED_MILLIS_NANOS + 7),
    Duration::from_nanos(EIGHT_HUNDRED_MILLIS_NANOS + 8),
    Duration::from_nanos(ONE_SECOND_NANOS - 1),
    Duration::from_nanos(ONE_SECOND_NANOS),
    Duration::from_nanos(ONE_SECOND_NANOS + 1),
    Duration::from_secs(2),
    Duration::from_secs(86_400),
    Duration::from_nanos(i64::MAX as u64),
    Duration::MAX,
  ];
  let mut rng = SplitMix64(0x1272_C4EC_A001);
  for _ in 0..CASES_PER_REGIME {
    timeouts.push(Duration::from_nanos(rng.in_range_inclusive(1, TWO_HUNDRED_MILLIS_NANOS - 1)));
    timeouts.push(Duration::from_nanos(rng.in_range_inclusive(TWO_HUNDRED_MILLIS_NANOS, EIGHT_HUNDRED_MILLIS_NANOS)));
    timeouts.push(Duration::from_nanos(rng.in_range_inclusive(EIGHT_HUNDRED_MILLIS_NANOS + 1, ONE_SECOND_NANOS)));
    timeouts.push(Duration::from_nanos(rng.in_range_inclusive(ONE_SECOND_NANOS + 1, SEVEN_DAYS_NANOS)));
  }
  timeouts
}

fn verify_check_interval(timeouts: &[Duration], compute: impl Fn(Duration) -> Duration) -> Result<(), String> {
  for (index, &timeout) in timeouts.iter().enumerate() {
    let actual = compute(timeout);
    let expected = pekko_timeout_check_interval(timeout);
    if actual != expected {
      return Err(format!("case {index} timeout={timeout:?}: expected {expected:?} | got {actual:?}"));
    }
    if actual > Duration::from_secs(1) {
      return Err(format!("case {index} timeout={timeout:?}: interval {actual:?} exceeds 1s cap"));
    }
    if timeout <= Duration::from_secs(1) && actual > timeout / 2 {
      return Err(format!("case {index} timeout={timeout:?}: interval {actual:?} exceeds half timeout"));
    }
  }
  Ok(())
}

#[test]
fn check_interval_matches_pekko_across_random_positive_timeouts() {
  let timeouts = sample_positive_timeouts();
  verify_check_interval(&timeouts, IdleTimeoutStage::check_interval).unwrap();
}

#[test]
fn rejects_mutant_using_ge_one_second_boundary() {
  let timeouts = sample_positive_timeouts();
  let diff = verify_check_interval(&timeouts, |timeout| {
    let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
    if nanos >= ONE_SECOND_NANOS {
      Duration::from_nanos(ONE_SECOND_NANOS)
    } else {
      IdleTimeoutStage::check_interval(timeout)
    }
  })
  .unwrap_err();
  assert_eq!(diff, "case 11 timeout=1s: expected 125ms | got 1s");
}

#[test]
fn rejects_mutant_without_100ms_floor() {
  let timeouts = sample_positive_timeouts();
  let diff = verify_check_interval(&timeouts, |timeout| {
    let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
    if nanos > ONE_SECOND_NANOS {
      Duration::from_nanos(ONE_SECOND_NANOS)
    } else {
      Duration::from_nanos((nanos / 8).min(nanos / 2))
    }
  })
  .unwrap_err();
  assert_eq!(diff, "case 1 timeout=2ns: expected 1ns | got 0ns");
}

#[test]
fn rejects_mutant_without_half_timeout_cap() {
  let timeouts = sample_positive_timeouts();
  let diff = verify_check_interval(&timeouts, |timeout| {
    let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
    if nanos > ONE_SECOND_NANOS {
      Duration::from_nanos(ONE_SECOND_NANOS)
    } else {
      Duration::from_nanos((nanos / 8).max(MIN_NANOS))
    }
  })
  .unwrap_err();
  assert_eq!(diff, "case 0 timeout=1ns: expected 0ns | got 100ms");
}
