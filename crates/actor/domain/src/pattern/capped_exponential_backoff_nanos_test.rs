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

use super::capped_exponential_backoff_nanos;

#[test]
fn zero_min_backoff_always_returns_zero() {
  for restart_count in [0, 1, 63, 64, 127, 128, u32::MAX] {
    assert_eq!(capped_exponential_backoff_nanos(restart_count, 0, 0), 0);
    assert_eq!(capped_exponential_backoff_nanos(restart_count, 0, 1_000_000), 0);
    assert_eq!(capped_exponential_backoff_nanos(restart_count, 0, u128::MAX), 0);
  }
}

#[test]
fn doubles_until_capped_at_max_nanos() {
  let min_ns = 100_000_000_u128;
  let max_ns = 1_000_000_000_u128;
  assert_eq!(capped_exponential_backoff_nanos(0, min_ns, max_ns), 100_000_000);
  assert_eq!(capped_exponential_backoff_nanos(1, min_ns, max_ns), 200_000_000);
  assert_eq!(capped_exponential_backoff_nanos(2, min_ns, max_ns), 400_000_000);
  assert_eq!(capped_exponential_backoff_nanos(3, min_ns, max_ns), 800_000_000);
  assert_eq!(capped_exponential_backoff_nanos(4, min_ns, max_ns), max_ns);
  assert_eq!(capped_exponential_backoff_nanos(127, min_ns, max_ns), max_ns);
  assert_eq!(capped_exponential_backoff_nanos(128, min_ns, max_ns), max_ns);
  assert_eq!(capped_exponential_backoff_nanos(u32::MAX, min_ns, max_ns), max_ns);
}

#[test]
fn min_greater_than_max_clamps_to_max() {
  assert_eq!(capped_exponential_backoff_nanos(0, 500, 100), 100);
  assert_eq!(capped_exponential_backoff_nanos(1, 500, 100), 100);
  assert_eq!(capped_exponential_backoff_nanos(128, 500, 100), 100);
  assert_eq!(capped_exponential_backoff_nanos(0, 500, 0), 0);
}

#[test]
fn preserves_values_above_u64_max_without_truncation() {
  let above_u64_max = u128::from(u64::MAX) + 1;
  let max_ns = above_u64_max * 4;
  assert_eq!(capped_exponential_backoff_nanos(0, above_u64_max, max_ns), above_u64_max);
  assert_eq!(capped_exponential_backoff_nanos(1, above_u64_max, max_ns), above_u64_max * 2);
  assert_eq!(capped_exponential_backoff_nanos(2, above_u64_max, max_ns), max_ns);
  assert_eq!(capped_exponential_backoff_nanos(3, above_u64_max, max_ns), max_ns);
}

#[test]
fn saturates_to_max_nanos_on_u128_overflow() {
  let half_u128 = 1_u128 << 127;
  assert_eq!(capped_exponential_backoff_nanos(0, half_u128, u128::MAX), half_u128);
  assert_eq!(capped_exponential_backoff_nanos(1, half_u128, u128::MAX), u128::MAX);
  assert_eq!(capped_exponential_backoff_nanos(127, 1, u128::MAX), half_u128);
  assert_eq!(capped_exponential_backoff_nanos(128, 1, u128::MAX), u128::MAX);
  assert_eq!(capped_exponential_backoff_nanos(u32::MAX, 1, u128::MAX), u128::MAX);
  assert_eq!(capped_exponential_backoff_nanos(1, u128::MAX, u128::MAX), u128::MAX);
}
