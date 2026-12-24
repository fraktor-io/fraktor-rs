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

use super::WheelDue;

const TICK: Duration = Duration::from_millis(10);
const TICK_NANOS: i64 = 10_000_000;

fn ticks(count: u32) -> Duration {
  TICK * count
}

#[test]
fn a_due_time_counts_from_the_start_of_the_wheel() {
  assert_eq!(WheelDue::after(3, Duration::from_nanos(4), TICK).map(WheelDue::nanos), Some(7));
  assert_eq!(WheelDue::after(3, Duration::ZERO, TICK).map(WheelDue::nanos), Some(3));
}

#[test]
fn the_longest_delay_counted_from_the_next_boundary_fits() {
  let longest = ticks(i32::MAX as u32);
  for elapsed in [0, 1, TICK_NANOS - 1, TICK_NANOS, 7 * TICK_NANOS + 3] {
    let to_boundary = (TICK_NANOS - elapsed % TICK_NANOS) % TICK_NANOS;
    let delay = Duration::from_nanos(to_boundary as u64) + longest;
    assert!(WheelDue::after(elapsed, delay, TICK).is_some(), "at {elapsed}");
  }
}

#[test]
fn a_time_that_would_wrap_the_tick_count_is_refused() {
  let longest = ticks(i32::MAX as u32);
  assert!(WheelDue::after(0, longest + TICK, TICK).is_some(), "the wheel has stepped tick 0 by then");
  assert_eq!(WheelDue::after(0, longest + TICK + Duration::from_nanos(1), TICK), None);
  assert_eq!(WheelDue::after(0, Duration::MAX, TICK), None);
  assert_eq!(WheelDue::after(i64::MAX, TICK, TICK), None);
}
