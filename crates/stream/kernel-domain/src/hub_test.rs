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

use super::ProducerDemand;

fn take(demand: ProducerDemand, count: usize) -> ProducerDemand {
  (0..count).fold(demand, |demand, _| demand.take_one().expect("demand is left"))
}

#[test]
fn a_producer_needs_a_buffer() {
  assert_eq!(ProducerDemand::new(0), None);
}

#[test]
fn the_threshold_is_half_of_the_buffer_rounded_up() {
  for (size, threshold) in [(1, 1), (2, 1), (3, 2), (4, 2), (5, 3)] {
    let mut demand = take(ProducerDemand::new(size).expect("a positive size"), size);
    let mut reads = 0;
    while demand.take_one().is_none() {
      demand = demand.on_read();
      reads += 1;
    }
    assert_eq!(reads, threshold, "size {size}");
  }
  assert!(ProducerDemand::new(usize::MAX).is_some());
}

// HubSpec.scala:102-153 "respect buffer size".
#[test]
fn demand_comes_back_after_every_threshold_reads() {
  let empty = take(ProducerDemand::new(3).expect("a positive size"), 3);
  assert_eq!(empty.take_one(), None);
  assert_eq!(empty.on_read().take_one(), None);
  let refilled = empty.on_read().on_read();
  assert_eq!(take(refilled, 2).take_one(), None);
}
