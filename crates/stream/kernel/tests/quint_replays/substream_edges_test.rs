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

//! Edges of `GroupByStage` and `SplitStage` that `specs/interface/substream_groupby_split_contract.qnt` leaves out.

use std::time::Duration;

use fraktor_stream_kernel::kernel::substream::{SplitDecision, SplitStage, SubstreamEvent, TooManySubstreamsOpenError};

use crate::substream_probe::{Item, Stage, SubstreamProbe};

#[test]
fn group_by_skips_the_elements_of_a_closed_key() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let first = probe.push_open(Item::Key(1));
  probe.cancel(&first);
  probe.push(Item::Key(1));
  assert!(first.is_closed() && probe.take_handle().is_none() && probe.observe().parent_in_pulled);
  let second = probe.push_open(Item::Key(2));
  probe.push(Item::Key(3));
  let error = probe.failure().expect("beyond the budget");
  assert_eq!(error.downcast_ref::<TooManySubstreamsOpenError>().expect("too many substreams").max_substreams(), 2);
  assert!(second.is_closed());
}

#[test]
fn split_when_puts_the_splitting_element_into_the_next_substream() {
  assert_eq!(SplitStage::when(|_: &Item| Ok(true)).decision(), SplitDecision::SplitBefore);
  let mut probe = SubstreamProbe::new(Stage::SplitWhen);
  let first = probe.push_open(Item::Key(1));
  probe.pull(&first);
  probe.pull(&first);
  let second = probe.push_open(Item::Split);
  probe.pull(&second);
  assert!(matches!(first.poll_event(), Some(SubstreamEvent::Element(Item::Key(1)))));
  assert!(matches!(first.poll_event(), Some(SubstreamEvent::Complete)));
  assert!(matches!(second.poll_event(), Some(SubstreamEvent::Element(Item::Split))));
  probe.finish();
  assert!(second.is_closed());
}

/// `Source.single` ends by itself, and the empty substream behind it takes the next element (`:646-654`).
#[test]
fn split_after_opens_a_substream_behind_a_first_element_that_splits() {
  let mut probe = SubstreamProbe::new(Stage::SplitAfter);
  let first = probe.push_open(Item::Split);
  assert!(!probe.observe().parent_in_pulled && probe.booked() == 0, "the stage waits and has no timer yet");
  probe.pull_out();
  let next = probe.take_handle().expect("the empty substream");
  assert!(!probe.observe().parent_in_pulled && probe.booked() == 1);
  probe.pull(&first);
  assert!(first.is_closed() && !next.is_closed() && !probe.observe().parent_in_pulled);
  probe.pull(&next);
  assert!(probe.observe().parent_in_pulled);
  probe.offer(Item::Key(7));
  assert!(matches!(next.poll_event(), Some(SubstreamEvent::Element(Item::Key(7)))));
}

/// Nobody can take the waiting substream any more, so the stage ends (`:637-640`).
#[test]
fn split_after_ends_behind_a_first_element_that_splits_once_downstream_cancelled() {
  let mut probe = SubstreamProbe::new(Stage::SplitAfter);
  let first = probe.push_open(Item::Split);
  probe.cancel_out();
  assert!(probe.observe().stage_completed && !first.is_closed());
  probe.pull(&first);
  assert!(matches!(first.poll_event(), Some(SubstreamEvent::Element(Item::Split))));
  assert!(first.is_closed());
}

/// `runSubstream` keeps a substream that `out` cannot take any more, so `in` waits (`:496-509`).
#[test]
fn group_by_holds_a_new_key_once_downstream_cancelled() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let first = probe.push_open(Item::Key(1));
  probe.pull(&first);
  probe.cancel_out();
  probe.pull(&first);
  probe.push(Item::Key(2));
  assert!(!probe.observe().parent_in_pulled);
  probe.cancel(&first);
  assert!(probe.observe().stage_completed);
}

#[test]
fn an_unused_substream_does_not_keep_a_completed_stream_open() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let unused = probe.push_open(Item::Key(1));
  probe.complete_in();
  assert!(!probe.observe().stage_completed, "the first element waits");
  probe.time_out();
  assert!(probe.observe().stage_completed && unused.is_closed());
}

#[test]
fn a_dropped_substream_that_nobody_used_ends_by_its_timeout() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  drop(probe.push_open(Item::Key(1)));
  probe.complete_in();
  probe.time_out();
  assert!(probe.observe().stage_completed);
}

/// A stage that opens substreams again and again keeps nothing of the ones that ended.
#[test]
fn group_by_releases_a_cancelled_substream_while_it_runs() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: true });
  let running = probe.push_open(Item::Key(0));
  probe.pull(&running);
  let held = probe.held_keys();
  for _ in 0..3 {
    let ended = probe.push_open(Item::Key(1));
    probe.pull(&ended);
    assert!(probe.held_keys() > held, "the stage holds the key of an open substream");
    probe.cancel(&ended);
    assert_eq!(probe.held_keys(), held);
  }
  assert!(!probe.observe().stage_completed);
}

/// The stage forgets the substream but keeps its element, so another key does not get through, and a
/// late consumer still gets every element (`onTimer`, `:511-520`; `onPull`, `:544-556`).
#[test]
fn a_late_consumer_gets_the_elements_of_a_substream_that_timed_out() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let late = probe.push_open(Item::Key(1));
  probe.push(Item::Key(1));
  probe.time_out();
  assert!(!probe.observe().parent_in_pulled, "`in` waits for the held element");
  for _ in 0..2 {
    probe.pull(&late);
    assert!(matches!(late.poll_event(), Some(SubstreamEvent::Element(Item::Key(1)))));
  }
  probe.pull(&late);
  assert!(probe.observe().parent_in_pulled);
  probe.push(Item::Key(1));
  assert!(late.poll_event().is_none(), "the key is closed");
}

#[test]
fn the_first_pull_ends_the_subscription_timeout() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let used = probe.push_open(Item::Key(1));
  probe.pull(&used);
  probe.wait_long();
  probe.pull(&used);
  probe.push(Item::Key(1));
  for _ in 0..2 {
    assert!(matches!(used.poll_event(), Some(SubstreamEvent::Element(Item::Key(1)))));
  }
}

/// Demand on `out` looks for the substream of the held element, and Pekko throws when the stage has
/// forgotten it (`:452-454`).
#[test]
fn demand_after_the_timeout_of_the_held_element_s_substream_fails_the_stage() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: false });
  let other = probe.push_open(Item::Key(1));
  let _late = probe.push_open(Item::Key(2));
  probe.pull(&other);
  probe.pull(&other);
  probe.offer(Item::Key(2));
  probe.time_out();
  assert!(probe.failure().is_none());
  probe.pull_out();
  assert!(probe.failure().is_some() && other.is_closed());
}

/// `completeSubStream` and `cancelTimer` go by the key, so what the consumer of a forgotten substream
/// does reaches the newer substream of the same key (`:529-535`, `:545`).
#[test]
fn a_forgotten_substream_acts_on_the_newer_one_of_its_key() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: true });
  let forgotten = probe.push_open(Item::Key(1));
  probe.time_out();
  let newer = probe.push_open(Item::Key(1));
  assert_eq!(probe.booked(), 1);
  probe.pull(&forgotten);
  assert_eq!(probe.booked(), 0, "the pull cancels the timer of the key");
  probe.cancel(&forgotten);
  probe.complete_in();
  assert!(probe.observe().stage_completed, "the newer substream left the map");
  assert!(newer.is_closed());
}

/// A new timer takes a number that was given back, and a key that still has a timer keeps its number.
#[test]
fn group_by_reuses_the_free_timer_numbers() {
  let mut probe = SubstreamProbe::new(Stage::GroupBy { recreation: true });
  let _first = probe.push_open(Item::Key(1));
  probe.advance(Duration::from_millis(1));
  let _second = probe.push_open(Item::Key(2));
  assert_eq!(probe.booked_numbers(), [0, 1]);
  probe.time_out();
  assert_eq!(probe.booked_numbers(), [1]);
  probe.time_out();
  assert_eq!(probe.booked(), 0);

  let third = probe.push_open(Item::Key(3));
  assert_eq!(probe.booked_numbers(), [1], "the number that was given back last");
  let fourth = probe.push_open(Item::Key(4));
  assert_eq!(probe.booked_numbers(), [0, 1]);
  // A cancelled substream leaves its timer booked until its key opens another one.
  probe.cancel(&third);
  probe.cancel(&fourth);
  let _fifth = probe.push_open(Item::Key(5));
  assert_eq!(probe.booked_numbers(), [0, 1, 2]);
  let again = probe.push_open(Item::Key(4));
  assert_eq!(probe.booked_numbers(), [0, 1, 2], "the key replaces its own timer");
  probe.pull(&again);
  assert_eq!(probe.booked_numbers(), [1, 2]);
}
