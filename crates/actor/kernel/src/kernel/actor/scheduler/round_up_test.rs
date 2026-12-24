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

use super::{round_up, wheel_deadline_rounded};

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
