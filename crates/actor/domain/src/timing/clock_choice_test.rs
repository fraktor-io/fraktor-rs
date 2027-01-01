// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

use super::ClockChoice;

#[test]
fn less_than_a_millisecond_chooses_the_real_time() {
  for nanos in [0, 1, 999_999] {
    assert_eq!(ClockChoice::decide(nanos), ClockChoice::Nano, "{nanos}");
  }
}

#[test]
fn a_longer_interval_counts_in_whole_milliseconds() {
  let longest = u128::MAX - u128::MAX % 1_000_000;
  let cases = [
    (1_000_000, 1_000_000),
    (1_000_001, 1_000_000),
    (1_999_999, 1_000_000),
    (2_000_000, 2_000_000),
    (1_000_000_000, 1_000_000_000),
    (u128::MAX, longest),
  ];
  for (nanos, update_nanos) in cases {
    assert_eq!(ClockChoice::decide(nanos), ClockChoice::Scheduled { update_nanos }, "{nanos}");
  }
}
