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

use super::{ReaderStep, UpstreamDemand};

fn arrivals(mut demand: UpstreamDemand) -> usize {
  let mut arrived = 0;
  while let Some(rest) = demand.after_element() {
    demand = rest;
    arrived += 1;
  }
  arrived
}

#[test]
fn the_request_stops_at_the_room_of_the_buffer() {
  assert_eq!(arrivals(UpstreamDemand::new().after_request(3, 16)), 3);
  assert_eq!(arrivals(UpstreamDemand::new().after_request(i64::MAX, 16)), 16);
  assert!(!UpstreamDemand::new().after_request(5, 0).is_pending());
}

#[test]
fn what_is_pending_is_not_requested_again() {
  let three = UpstreamDemand::new().after_request(3, 16);
  assert_eq!(three.after_request(2, 16), three);
  assert_eq!(arrivals(three.after_request(5, 16)), 5);
  assert!(three.is_pending());
}

#[test]
fn a_subscriber_reads_only_what_it_asked_for() {
  assert_eq!(ReaderStep::of(1, 1, false), ReaderStep::Dispatch);
  assert_eq!(ReaderStep::of(0, 1, true), ReaderStep::Wait);
  assert_eq!(ReaderStep::of(5, 0, false), ReaderStep::Wait);
}

#[test]
fn a_subscriber_that_has_everything_completes_without_a_request() {
  assert_eq!(ReaderStep::of(0, 0, true), ReaderStep::Finish);
  assert_eq!(ReaderStep::of(5, 0, true), ReaderStep::Finish);
}
