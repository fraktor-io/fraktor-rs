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

extern crate std;

use std::vec::Vec;

use super::{ReplayFilterBounds, ReplayFilterConfigError, ReplaySession, ResponseOrder, StoredNumbers};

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
fn a_deletion_ends_at_the_highest_number_and_does_not_lower_it() {
  let numbers = StoredNumbers::NONE.store(1).store(3).store(2);
  assert_eq!(numbers.highest(), 3);
  assert_eq!([0, 2, 3, u64::MAX].map(|to| numbers.deletion_end(to)), [0, 2, 3, 3]);
  assert_eq!([0, 1, 2, 3].map(|number| numbers.deletes(2, number)), [false, true, true, false]);
  assert_eq!(StoredNumbers::NONE.deletion_end(u64::MAX), 0);
}

#[test]
fn a_replay_shows_the_numbers_between_its_bounds() {
  let numbers = StoredNumbers::NONE.store(3);
  assert_eq!([1, 2, 3, 4].map(|number| numbers.shows(2, u64::MAX, number)), [false, true, true, false]);
  assert_eq!([1, 2, 3].map(|number| numbers.shows(1, 2, number)), [true, true, false]);
  assert!(!StoredNumbers::NONE.shows(0, u64::MAX, 0));
}

#[test]
fn a_replay_hands_over_no_more_events_than_a_collection_takes() {
  let limits = [0, 1, 2_147_483_647, 2_147_483_648, u64::MAX].map(StoredNumbers::replay_limit);
  assert_eq!(limits, [0, 1, 2_147_483_647, 2_147_483_647, 2_147_483_647]);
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

/// Splits a request into batches and reads them from a store with the events 1 to `highest`.
fn read_in_batches((from, to): (u64, u64), max: u64, highest: u64, batch_size: u64) -> Vec<u64> {
  let mut events = Vec::new();
  let mut session = ReplaySession::new(from, to, max, highest);
  while let Some(batch) = session {
    let end = batch.batch_end(batch_size);
    let limit = usize::try_from(batch.remaining()).expect("a small limit");
    let read: Vec<u64> = (batch.next()..=end).filter(|number| *number > 0).take(limit).collect();
    let replayed = u64::try_from(read.len()).expect("a small batch");
    events.extend(read);
    session = batch.complete_batch(end, replayed).and_then(ReplaySession::acknowledge);
  }
  events
}

#[test]
fn batches_of_any_size_read_what_one_replay_reads() {
  for highest in 0..=5 {
    for (from, to) in (0..=6).flat_map(|from| (0..=6).map(move |to| (from, to))) {
      for max in 0..=6 {
        let limit = usize::try_from(max).expect("a small limit");
        let at_once: Vec<u64> = (from.max(1)..=to.min(highest)).take(limit).collect();
        for batch_size in 1..=6 {
          let in_batches = read_in_batches((from, to), max, highest, batch_size);
          assert_eq!(in_batches, at_once, "{from} to {to} of {highest}, {max} at most, by {batch_size}");
        }
      }
    }
  }
}

#[test]
fn responses_are_delivered_by_their_numbers_whatever_comes_first() {
  for first in 1..=5 {
    let mut order = ResponseOrder::new();
    let (mut waiting, mut delivered) = (Vec::new(), Vec::new());
    for number in (first..=5).chain((1..first).rev()) {
      waiting.push(number);
      while let Some((next, number)) = waiting.iter().find_map(|number| Some((order.deliver(*number)?, *number))) {
        order = next;
        delivered.push(number);
      }
    }
    assert_eq!(delivered, [1, 2, 3, 4, 5], "response {first} came first");
  }
}

#[test]
fn replay_filter_bounds_refuses_zero_and_accepts_positive_values() {
  assert_eq!(ReplayFilterBounds::new(0, 10), Err(ReplayFilterConfigError::ZeroWindowSize));
  assert_eq!(ReplayFilterBounds::new(0, 0), Err(ReplayFilterConfigError::ZeroWindowSize));
  assert_eq!(ReplayFilterBounds::new(10, 0), Err(ReplayFilterConfigError::ZeroMaxOldWriters));
  assert_eq!(std::format!("{}", ReplayFilterConfigError::ZeroWindowSize), "windowSize must be > 0");
  assert_eq!(std::format!("{}", ReplayFilterConfigError::ZeroMaxOldWriters), "maxOldWriters must be > 0");

  let unit = ReplayFilterBounds::new(1, 1).expect("1 is valid");
  assert_eq!((unit.window_size(), unit.max_old_writers()), (1, 1));
  assert_eq!((ReplayFilterBounds::DEFAULT.window_size(), ReplayFilterBounds::DEFAULT.max_old_writers()), (100, 10));
}
