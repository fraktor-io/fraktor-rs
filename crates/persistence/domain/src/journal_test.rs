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

//! What the judgments of a journal decide at their limits.

use super::{ReplaySession, ResponseOrder};

#[test]
fn a_response_waits_for_all_earlier_ones_and_comes_once() {
  let order = ResponseOrder::new();
  assert_eq!(order.deliver(0), None);
  assert_eq!(order.deliver(2), None);
  let order = order.deliver(1).expect("the first response");
  assert_eq!(order.deliver(1), None);
  assert_eq!(order.awaited(), Some(2));
}

#[test]
fn a_session_has_something_to_replay() {
  assert_eq!(ReplaySession::new(1, u64::MAX, u64::MAX, 0), None);
  assert_eq!(ReplaySession::new(4, u64::MAX, u64::MAX, 3), None);
  assert_eq!(ReplaySession::new(1, 3, 0, 3), None);
  let session = ReplaySession::new(3, u64::MAX, u64::MAX, 3).expect("one event");
  assert_eq!(session.batch_end(1000), 3);
}

#[test]
fn a_batch_ends_at_its_size_and_at_the_end_of_the_range() {
  let session = ReplaySession::new(1, 25, u64::MAX, 25).expect("events");
  assert_eq!(session.batch_end(10), 10);
  let session = session.complete_batch(10, 10).expect("more events");
  assert_eq!((session.next(), session.batch_end(10)), (11, 20));
  let session = session.complete_batch(20, 0).expect("more events");
  assert_eq!(session.batch_end(10), 25);
  assert_eq!(session.complete_batch(25, 5), None);

  let last = ReplaySession::new(u64::MAX, u64::MAX, 1, u64::MAX).expect("the last number");
  assert_eq!(last.batch_end(1000), u64::MAX);
  assert_eq!(last.complete_batch(u64::MAX, 0), None);
}

#[test]
fn a_session_ends_at_its_limit() {
  let session = ReplaySession::new(1, 25, 12, 25).expect("events");
  let session = session.complete_batch(10, 10).expect("two more events");
  assert_eq!(session.remaining(), 2);
  assert_eq!(session.complete_batch(20, 2), None);
}

#[test]
fn only_an_awaited_acknowledgement_counts() {
  let session = ReplaySession::new(1, 25, 25, 25).expect("events");
  assert_eq!(session.acknowledge(), None);
  let acknowledged = session.complete_batch(10, 10).and_then(ReplaySession::acknowledge).expect("awaited");
  assert_eq!(acknowledged.acknowledge(), None);
}
