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

use super::{DemandSignal, PartitionIntake, ProducerDemand};

fn take(demand: ProducerDemand, count: usize) -> ProducerDemand {
  (0..count).fold(demand, |demand, _| demand.take_one().expect("demand is left"))
}

#[test]
fn a_producer_needs_a_buffer() {
  assert_eq!(DemandSignal::new(0), None);
}

#[test]
fn new_demand_is_due_after_half_of_the_buffer_rounded_up() {
  for (size, half) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 3), (usize::MAX, usize::MAX / 2 + 1)] {
    let mut signal = DemandSignal::new(size).expect("a positive size");
    for _ in 0..half.min(8) - 1 {
      let (next, due) = signal.on_element();
      assert_eq!(due, None, "size {size}");
      signal = next;
    }
    if half <= 8 {
      let (next, due) = signal.on_element();
      assert_eq!((next, due), (DemandSignal::new(size).expect("a positive size"), Some(half)), "size {size}");
    }
  }
}

// HubSpec.scala:102-153 "respect buffer size".
#[test]
fn a_producer_asks_only_with_demand() {
  let empty = take(ProducerDemand::new(3), 3);
  assert_eq!(empty.take_one(), None);
  assert_eq!(take(empty.add(2), 2).take_one(), None);
}

#[test]
fn a_partition_hub_needs_a_buffer() {
  assert_eq!(PartitionIntake::new(0, 0), None);
}

// Hub.scala:1335-1336, 1348-1352, 1411-1413.
#[test]
fn a_partition_hub_starts_once_with_enough_consumers() {
  let intake = PartitionIntake::new(2, 4).expect("a positive size");
  assert!(!intake.asks_at_once());
  let one = intake.on_registrations(1);
  assert!(!one.routes(1) && !one.goes_on(0));

  let started = one.on_registrations(2);
  assert!(started.routes(2) && started.goes_on(0));
  assert!(started.routes(1), "the number counts for the start only");
  assert!(started.on_registrations(1).routes(1));
}

#[test]
fn elements_wait_while_nobody_is_attached() {
  let intake = PartitionIntake::new(0, 2).expect("a positive size");
  assert!(intake.asks_at_once() && !intake.routes(0));
  assert!(!intake.goes_on(0), "nobody has been attached");
  let started = intake.on_registrations(1);
  assert!(started.routes(1) && !started.routes(0));
}

// Hub.scala:1339-1346, 1383-1386.
#[test]
fn a_full_partition_hub_does_not_go_on() {
  let started = PartitionIntake::new(0, 2).expect("a positive size").on_registrations(1);
  assert_eq!([0, 1, 2, 3].map(|buffered| started.has_room(buffered)), [true, true, false, false]);
  assert_eq!([0, 1, 2, 3].map(|buffered| started.goes_on(buffered)), [true, true, false, false]);
}

// Hub.scala:1296, 1479-1484.
#[test]
fn a_partition_hub_hears_of_half_a_buffer_rounded_up() {
  for (size, half) in [(1, 1), (2, 1), (3, 2), (8, 4), (usize::MAX, usize::MAX / 2 + 1)] {
    let intake = PartitionIntake::new(0, size).expect("a positive size");
    assert!(intake.is_half_full(half), "size {size}");
    assert!(!intake.is_half_full(half - 1) && !intake.is_half_full(half + 1), "size {size}");
  }
}
