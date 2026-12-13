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

use crate::kernel::actor::scheduler::{fixed_rate_next_deadline, round_up, wheel_deadline_rounded};

#[test]
fn round_up_satisfies_invariant_across_boundary_delays() {
  let tick = Duration::from_millis(10);
  let cases = [
    (Duration::ZERO, Duration::ZERO),
    (Duration::from_nanos(1), Duration::from_millis(10)),
    (Duration::from_millis(5), Duration::from_millis(10)),
    (Duration::from_millis(9), Duration::from_millis(10)),
    (Duration::from_millis(10), Duration::from_millis(10)),
    (Duration::from_millis(11), Duration::from_millis(20)),
    (Duration::from_millis(19), Duration::from_millis(20)),
    (Duration::from_millis(20), Duration::from_millis(20)),
    (Duration::from_millis(25), Duration::from_millis(30)),
  ];

  for (delay, expected) in cases {
    let rounded = round_up(delay, tick);
    assert_eq!(rounded, expected, "delay={delay:?}");
    if delay.is_zero() {
      assert!(rounded.is_zero());
    } else {
      assert!(rounded >= delay);
      assert_eq!(rounded.as_nanos() % tick.as_nanos(), 0);
      assert!(rounded.as_nanos() - delay.as_nanos() < tick.as_nanos());
    }
  }
}

#[test]
fn round_up_saturates_without_panicking_near_duration_max() {
  let tick = Duration::from_millis(10);
  let rounded = round_up(Duration::MAX, tick);
  assert_eq!(rounded, Duration::MAX);
}

#[test]
fn wheel_deadline_rounded_snaps_base_time_and_delay_to_tick_boundaries() {
  let tick = Duration::from_millis(10);
  // At origin 0: 1 ns rounds up to 10 ms.
  assert_eq!(wheel_deadline_rounded(0, Duration::ZERO, Duration::from_nanos(1), tick), Some(Duration::from_millis(10)));
  // Off-phase at 3 ms with 10 ms delay: ceil(3/10) + 1 = 2 -> 20 ms.
  assert_eq!(
    wheel_deadline_rounded(0, Duration::from_millis(3), Duration::from_millis(10), tick),
    Some(Duration::from_millis(20))
  );
  // Exact boundary at 10 ms with 10 ms delay: ceil(10/10) + 1 = 2 -> 20 ms.
  assert_eq!(
    wheel_deadline_rounded(0, Duration::from_millis(10), Duration::from_millis(10), tick),
    Some(Duration::from_millis(20))
  );
  // Overflow near Duration::MAX returns None.
  assert_eq!(wheel_deadline_rounded(0, Duration::MAX, Duration::from_millis(10), tick), None);
}

#[test]
fn fixed_rate_next_deadline_tracks_non_multiple_drift_and_catchup() {
  let tick = Duration::from_millis(10);
  let period = Duration::from_millis(15);
  // 1st fire at 20 ms (expected 15 ms): drift=5 ms, next_delay=10 ms -> 30 ms.
  let (d2, e2) =
    fixed_rate_next_deadline(0, Duration::from_millis(20), period, Duration::from_millis(15).as_nanos() as i128, tick)
      .unwrap();
  assert_eq!(d2, Duration::from_millis(30));
  assert_eq!(e2, Duration::from_millis(30).as_nanos() as i128);
  // 2nd fire at 30 ms (expected 30 ms): drift=0 ms, next_delay=15 ms -> ticks=1 -> 40 ms.
  let (d3, e3) = fixed_rate_next_deadline(0, d2, period, e2, tick).unwrap();
  assert_eq!(d3, Duration::from_millis(40));
  assert_eq!(e3, Duration::from_millis(45).as_nanos() as i128);
  // 3rd fire at 40 ms (expected 45 ms): drift=-5 ms, next_delay=20 ms -> ticks=2 -> 60 ms.
  let (d4, _) = fixed_rate_next_deadline(0, d3, period, e3, tick).unwrap();
  assert_eq!(d4, Duration::from_millis(60));
}
