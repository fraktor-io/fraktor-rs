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

// Checked against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f).
// The average and rate expectations follow org.apache.pekko.testkit.metrics.KnownOpsInTimespanTimer.

use core::time::Duration;
use std::time::UNIX_EPOCH;

use super::{average_nanos, duration_nanos_saturating, epoch_nanos_at, operations_per_second};

const MAX_NANOS: u64 = i64::MAX as u64;

#[test]
fn epoch_reading_clamps_to_the_signed_nanosecond_range() {
  // Windows SystemTime uses 100 ns ticks. Use the adjacent representable readings there.
  let tick = if cfg!(windows) { 100 } else { 1 };
  let max_aligned = MAX_NANOS - MAX_NANOS % tick;
  let before_epoch = UNIX_EPOCH - Duration::from_nanos(tick);
  assert_eq!(
    UNIX_EPOCH.duration_since(before_epoch).expect("the fixture is before the epoch"),
    Duration::from_nanos(tick)
  );
  assert_eq!(epoch_nanos_at(before_epoch), 0);

  for (input, expected) in [
    (0, 0),
    (tick, tick as i64),
    (max_aligned - tick, (max_aligned - tick) as i64),
    (max_aligned, max_aligned as i64),
    (max_aligned + tick, i64::MAX),
  ] {
    let time = UNIX_EPOCH + Duration::from_nanos(input);
    assert_eq!(
      time.duration_since(UNIX_EPOCH).expect("the fixture is at or after the epoch"),
      Duration::from_nanos(input)
    );
    assert_eq!(epoch_nanos_at(time), expected, "epoch difference {input} ns");
  }
}

#[test]
fn stopped_duration_clamps_to_the_signed_nanosecond_range() {
  let cases = [(0, 0), (1, 1), (MAX_NANOS - 1, i64::MAX - 1), (MAX_NANOS, i64::MAX), (MAX_NANOS + 1, i64::MAX)];
  for (input, expected) in cases {
    assert_eq!(duration_nanos_saturating(Duration::from_nanos(input)), expected, "stopped duration {input} ns");
  }
}

#[test]
fn rate_uses_the_saturated_stopped_duration() {
  // MAX + 1 rounds to the same f64 as MAX. MAX + 4096 gives a different rate.
  let elapsed = duration_nanos_saturating(Duration::from_nanos(MAX_NANOS + 4096));
  assert_eq!(operations_per_second(elapsed, 1), 1.084_202_172_485_504_3e-10);
}

#[test]
fn fixed_signed_elapsed_values_define_average_and_rate() {
  for (elapsed, ops, average, rate) in [
    (-10, 3, -3, -300_000_000.0),
    (10, 3, 3, 300_000_000.0),
    (10, -3, -3, -300_000_000.0),
    (-10, 0, i64::MIN, -0.0),
    (10, 0, i64::MAX, 0.0),
    (0, 0, 0, f64::NAN),
    (0, 3, 0, f64::INFINITY),
    (0, -3, 0, f64::NEG_INFINITY),
    (9_007_199_254_740_993, 1, 9_007_199_254_740_992, 1.110_223_024_625_156_4e-7),
  ] {
    assert_eq!(average_nanos(elapsed, ops), average, "elapsed {elapsed}, ops {ops}");
    let actual = operations_per_second(elapsed, ops);
    if rate.is_nan() {
      assert!(actual.is_nan(), "elapsed {elapsed}, ops {ops}, rate {actual}");
    } else {
      assert_eq!(actual.to_bits(), rate.to_bits(), "elapsed {elapsed}, ops {ops}, rate {actual}, expected {rate}");
    }
  }
}

#[test]
fn nonzero_operation_counts_can_round_the_average_to_the_signed_minimum() {
  for (elapsed, ops) in [(-i64::MAX, 1), (i64::MAX, -1)] {
    assert_eq!(average_nanos(elapsed, ops), i64::MIN, "elapsed {elapsed}, ops {ops}");
    assert_eq!(operations_per_second(elapsed, ops), -1.084_202_172_485_504_3e-10);
  }
}
