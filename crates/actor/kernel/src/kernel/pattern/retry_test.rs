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

use fraktor_actor_domain::pattern::capped_exponential_backoff_nanos;

use super::{calculate_delay, calculate_delay_with_jitter, seed_calculate_delay};

mod retry_mbt_test;

fn jittered() -> Duration {
  calculate_delay(0, Duration::from_millis(100), Duration::from_secs(1), 1.0)
}

// Regression (#2401): the jitter follows the seed a runtime gives, so
// processes seeded apart retry apart, as `ThreadLocalRandom` makes them in
// Pekko's `RetrySupport.calculateDelay`, and `random_factor == 0.0` never
// consumes a draw from the shared jitter sequence. Kept in one test so no
// concurrent unit test in this binary can interleave with the shared seed.
#[test]
fn the_jitter_follows_the_seed() {
  seed_calculate_delay(7);
  let first = jittered();
  seed_calculate_delay(7);
  assert_eq!(jittered(), first, "the same seed gives the same delay");
  seed_calculate_delay(8);
  assert_ne!(jittered(), first, "another seed gives another delay");

  let (min, max) = (Duration::from_millis(100), Duration::from_secs(10));
  seed_calculate_delay(99);
  let expected_first_draw = calculate_delay(0, min, max, 0.5);
  seed_calculate_delay(99);
  assert_eq!(calculate_delay(2, min, max, 0.0), Duration::from_millis(400));
  assert_eq!(calculate_delay(0, min, max, 0.5), expected_first_draw);
}

#[test]
fn a_zero_random_factor_keeps_the_base_delay() {
  let (min, max) = (Duration::from_millis(100), Duration::from_secs(10));
  for jitter in [0.0, 0.5, 0.999] {
    assert_eq!(calculate_delay_with_jitter(2, min, max, 0.0, jitter), Duration::from_millis(400));
    assert_eq!(calculate_delay_with_jitter(2, min, max, -0.0, jitter), Duration::from_millis(400));
  }
}

#[test]
fn the_jittered_delay_is_never_below_the_base_delay() {
  let (min, max) = (Duration::from_millis(100), Duration::from_secs(10));
  for random_factor in [0.2, 1.0, 2.0, 23.0] {
    for restart_count in [0, 3, 10, 128, u32::MAX] {
      let base_ns = capped_exponential_backoff_nanos(restart_count, min.as_nanos(), max.as_nanos());
      let base = Duration::new((base_ns / 1_000_000_000) as u64, (base_ns % 1_000_000_000) as u32);
      for jitter in [0.0, 0.25, 0.5, 0.999] {
        let delay = calculate_delay_with_jitter(restart_count, min, max, random_factor, jitter);
        assert!(delay >= base, "{delay:?} < {base:?} at count {restart_count}, factor {random_factor}");
      }
    }
  }
}

#[test]
fn the_jitter_multiplies_the_base_delay_and_may_exceed_the_max_backoff() {
  // `RetrySupport.scala:409-410` and `Supervision.scala:194-195` multiply after `maxBackoff.min(..)`.
  let (min, max) = (Duration::from_millis(100), Duration::from_secs(1));
  assert_eq!(calculate_delay_with_jitter(10, min, max, 2.0, 0.5), Duration::from_secs(2));
  assert_eq!(calculate_delay_with_jitter(0, min, max, 23.0, 0.5), Duration::from_millis(1250));
}

#[test]
fn zero_and_inverted_bounds_match_pekko_semantics() {
  assert_eq!(calculate_delay_with_jitter(0, Duration::ZERO, Duration::from_secs(5), 0.5, 0.5), Duration::ZERO);
  assert_eq!(calculate_delay_with_jitter(u32::MAX, Duration::ZERO, Duration::from_secs(5), 0.5, 0.5), Duration::ZERO);
  assert_eq!(calculate_delay_with_jitter(0, Duration::from_secs(5), Duration::ZERO, 0.5, 0.5), Duration::ZERO);
  // `maxBackoff.min(minBackoff * 2^restartCount)` clamps to `maxBackoff` when `min > max`.
  assert_eq!(
    calculate_delay_with_jitter(0, Duration::from_secs(5), Duration::from_secs(2), 0.0, 0.5),
    Duration::from_secs(2)
  );
}

#[test]
fn large_durations_above_u64_max_nanos_are_not_truncated() {
  // 2^63 ns * 3 = 3 * 2^63 ns exceeds u64::MAX ns (~1.84e19), but fits in Duration (u128 ns).
  let min = Duration::from_nanos(1 << 63);
  let max = Duration::from_nanos(u64::MAX - 1);
  let delay = calculate_delay_with_jitter(0, min, max, 4.0, 0.5);
  assert!(delay > max, "expected u128 nanosecond calculation without u64 truncation, got {delay:?}");

  // Durations with > u64::MAX nanoseconds double accurately up to max_backoff.
  let twenty_billion_secs = Duration::from_secs(20_000_000_000);
  let fifty_billion_secs = Duration::from_secs(50_000_000_000);
  assert_eq!(
    calculate_delay_with_jitter(0, twenty_billion_secs, fifty_billion_secs, 0.0, 0.0),
    Duration::from_secs(20_000_000_000)
  );
  assert_eq!(
    calculate_delay_with_jitter(1, twenty_billion_secs, fifty_billion_secs, 0.0, 0.0),
    Duration::from_secs(40_000_000_000)
  );
  assert_eq!(
    calculate_delay_with_jitter(2, twenty_billion_secs, fifty_billion_secs, 0.0, 0.0),
    Duration::from_secs(50_000_000_000)
  );
}

#[test]
fn overflow_and_non_finite_factors_fall_back_to_max_backoff() {
  let min = Duration::new(u64::MAX / 2 + 1, 0);
  let max = Duration::MAX;
  // Exceeds Duration::MAX when multiplied by 1 + 0.5 * 4.0 = 3.0.
  assert_eq!(calculate_delay_with_jitter(0, min, max, 4.0, 0.5), max);

  let (small_min, small_max) = (Duration::from_millis(100), Duration::from_secs(1));
  assert_eq!(calculate_delay_with_jitter(0, small_min, small_max, f64::NAN, 0.5), small_max);
  assert_eq!(calculate_delay_with_jitter(0, small_min, small_max, f64::INFINITY, 0.5), small_max);
  assert_eq!(calculate_delay_with_jitter(0, small_min, small_max, f64::NEG_INFINITY, 0.5), small_max);
  assert_eq!(calculate_delay_with_jitter(0, small_min, small_max, -4.0, 0.5), small_max);
}
