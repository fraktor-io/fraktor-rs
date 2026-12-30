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

use super::TimerCadence;

#[test]
fn late_delivery_preserves_only_the_fixed_rate_phase() {
  assert_eq!(TimerCadence::Once.next_deadline(2, 5), None);
  let delay = TimerCadence::fixed_delay(2).expect("positive delay");
  assert_eq!(delay.next_deadline(2, 5), Some(7));
  let rate = TimerCadence::fixed_rate(2).expect("positive period");
  assert_eq!(rate.next_deadline(2, 5), Some(4));
  assert_eq!(rate.next_deadline(4, 5), Some(6));
}

#[test]
fn repeating_timers_advance_across_clock_wrap() {
  let rate = TimerCadence::fixed_rate(1).expect("minimum positive period");
  assert_eq!(rate.next_deadline(i64::MAX, 0), Some(i64::MIN));
  let delay = TimerCadence::fixed_delay(1).expect("minimum positive delay");
  assert_eq!(delay.next_deadline(0, i64::MAX), Some(i64::MIN));
}

#[test]
fn repeating_timers_accept_only_positive_periods() {
  for interval in [i64::MIN, -1, 0] {
    assert_eq!(TimerCadence::fixed_delay(interval), None);
    assert_eq!(TimerCadence::fixed_rate(interval), None);
  }
  for interval_nanos in [1, i64::MAX] {
    assert_eq!(TimerCadence::fixed_delay(interval_nanos), Some(TimerCadence::FixedDelay { interval_nanos }));
    assert_eq!(TimerCadence::fixed_rate(interval_nanos), Some(TimerCadence::FixedRate { interval_nanos }));
  }
}
