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

//! Ports of the `MergeHub` buffer tests of `HubSpec.scala`.

use fraktor_stream_kernel::kernel::hub::{HubPeerStatus, HubPoll, MergeHub, MergeHubProducer};

fn active_producer(hub: &MergeHub<u32>) -> MergeHubProducer<u32> {
  let producer = hub.producer();
  assert!(hub.process_registration());
  assert!(matches!(producer.status(), HubPeerStatus::Active));
  producer
}

fn read(hub: &MergeHub<u32>) -> u32 {
  match hub.pull() {
    | HubPoll::Element(element) => element,
    | other => panic!("expected an element, got {other:?}"),
  }
}

/// Pushes from `next` on until the hub hands an element back, and returns how many it took.
fn push_until_refused(producer: &MergeHubProducer<u32>, next: u32) -> u32 {
  (0..100).find(|taken| producer.push(next + taken) == Err(next + taken)).expect("the hub never refused an element")
}

// HubSpec.scala:102-153 "respect buffer size".
#[test]
fn a_producer_waits_until_half_of_its_buffer_is_read() {
  let hub = MergeHub::new(3, 0);
  let producer = active_producer(&hub);
  assert_eq!(push_until_refused(&producer, 1), 3);

  assert_eq!(read(&hub), 1);
  assert_eq!(push_until_refused(&producer, 4), 0);

  assert_eq!(read(&hub), 2);
  assert_eq!(push_until_refused(&producer, 4), 2);

  assert_eq!(read(&hub), 3);
  assert_eq!(push_until_refused(&producer, 6), 0);

  assert_eq!(read(&hub), 4);
  assert_eq!(push_until_refused(&producer, 6), 2);
}

#[test]
fn a_buffer_of_one_takes_an_element_after_each_read() {
  let hub = MergeHub::new(1, 0);
  let producer = active_producer(&hub);
  for element in 0..4 {
    assert_eq!(push_until_refused(&producer, element), 1);
    assert_eq!(read(&hub), element);
  }
}

#[test]
fn a_full_producer_does_not_hold_back_another() {
  let hub = MergeHub::new(2, 0);
  let (full, other) = (active_producer(&hub), active_producer(&hub));
  assert_eq!(push_until_refused(&full, 10), 2);
  assert_eq!(push_until_refused(&other, 20), 2);

  assert_eq!(read(&hub), 10);
  assert_eq!(push_until_refused(&other, 22), 0);
  assert_eq!(push_until_refused(&full, 12), 1);
}

// HubSpec.scala:216-250: the total buffer only stops new producers.
#[test]
fn an_admitted_producer_goes_on_when_the_total_buffer_is_full() {
  let hub = MergeHub::new(4, 3);
  let producer = active_producer(&hub);
  assert_eq!((producer.push(1), producer.push(2), producer.push(3)), (Ok(()), Ok(()), Ok(())));

  assert!(matches!(hub.producer().status(), HubPeerStatus::Completed));
  assert_eq!((producer.push(4), hub.buffered()), (Ok(()), 4));
  assert_eq!(producer.push(5), Err(5));
}
