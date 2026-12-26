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

use super::WheelSlot;

const TICK: i64 = 10_000_000;
const MASK: usize = 31;

fn slot(elapsed: i64, delay_ticks: i32, wheel_tick: i32) -> (i32, usize) {
  let slot = WheelSlot::for_task(elapsed, TICK, delay_ticks, wheel_tick, MASK);
  (slot.offset(), slot.bucket())
}

#[test]
fn a_due_time_inside_a_tick_is_rounded_up() {
  assert_eq!(slot(0, 10, 0), (10, 10));
  assert_eq!(slot(1, 10, 0), (11, 11));
  assert_eq!(slot(TICK, 10, 0), (11, 11));
}

#[test]
fn a_tick_that_the_wheel_has_passed_lies_behind_it() {
  let is_passed = |wheel_tick| WheelSlot::for_task(0, TICK, 10, wheel_tick, MASK).is_passed();
  assert_eq!((slot(0, 10, 10), is_passed(10)), ((0, 10), false));
  assert_eq!((slot(0, 10, 11), is_passed(11)), ((-1, 10), true));
  assert_eq!((slot(0, 10, 51), is_passed(51)), ((-41, 10), true));
}

#[test]
fn a_delay_longer_than_a_turn_of_the_wheel_keeps_its_ticks() {
  assert_eq!(slot(0, 70, 40), (30, 6));
}

#[test]
fn the_offset_holds_when_the_tick_wraps_around() {
  let elapsed = (i64::from(i32::MAX) - 1) * TICK;
  assert_eq!(slot(elapsed, 10, i32::MAX - 1), (10, 6 + 2));
  assert_eq!(slot(elapsed, 1, i32::MIN), (-1, 31));
}

/// The offset of the first task out of reach wraps around, and the task would
/// count as overdue.
#[test]
fn a_slot_reaches_as_far_as_its_offset_counts() {
  let far = i64::from(i32::MAX) - 1;
  assert!(WheelSlot::reaches(far as u64, 1));
  assert_eq!(slot((far - 1) * TICK + 1, 1, 0).0, i32::MAX);
  assert!(!WheelSlot::reaches(far as u64 + 1, 1));
  assert_eq!(slot(far * TICK + 1, 1, 0).0, i32::MIN);
}
