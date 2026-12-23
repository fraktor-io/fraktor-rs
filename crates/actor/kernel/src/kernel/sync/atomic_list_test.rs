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

//! The list that senders share, with a sender stopped between the two steps of
//! its push while the rest goes on.

use alloc::boxed::Box;
use core::ops::ControlFlow;
use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::vec::Vec;

use super::{AtomicList, LatestFirst, ListNode};
use crate::kernel::sync::Arc;

type Pushed = ControlFlow<Result<(), u32>, Box<ListNode<u32>>>;

fn list_of(values: impl IntoIterator<Item = u32>) -> AtomicList<u32> {
  let list = AtomicList::new();
  push_all(&list, values);
  list
}

fn push_all(list: &AtomicList<u32>, values: impl IntoIterator<Item = u32>) {
  for value in values {
    assert_eq!(list.push(value), Ok(()), "an open list takes every value");
  }
}

fn in_order(taken: LatestFirst<u32>) -> Vec<u32> {
  let mut values: Vec<_> = taken.map(|node| node.value).collect();
  values.reverse();
  values
}

fn relinked(step: Pushed) -> Box<ListNode<u32>> {
  match step {
    | ControlFlow::Continue(node) => node,
    | ControlFlow::Break(outcome) => panic!("the push ended although the front had changed: {outcome:?}"),
  }
}

#[test]
fn a_take_gives_every_value_and_leaves_an_empty_list() {
  let list = AtomicList::new();
  assert!(!list.holds_value() && !list.is_closed());
  assert!(in_order(list.take()).is_empty());
  for batch in 1..=4 {
    push_all(&list, 0..batch);
    assert!(list.holds_value());
    assert_eq!(in_order(list.take()), (0..batch).collect::<Vec<_>>());
    assert!(!list.holds_value() && !list.is_closed());
  }
}

#[test]
fn a_sender_stopped_on_its_way_holds_up_neither_senders_nor_a_taker() {
  let list = list_of([1]);
  let stopped = list.link(ListNode::new(2));
  push_all(&list, [3]);
  assert_eq!(in_order(list.take()), [1, 3], "the value of the stopped sender is not on the list yet");

  let stopped = relinked(list.publish(stopped));
  assert_eq!(list.publish(stopped).break_value(), Some(Ok(())));
  push_all(&list, [4]);
  assert_eq!(in_order(list.take()), [2, 4]);
}

#[test]
fn a_close_passes_a_stopped_sender_and_hands_its_value_back() {
  let list = list_of([1]);
  let stopped = list.link(ListNode::new(2));
  assert_eq!(in_order(list.close()), [1]);
  assert!(list.is_closed() && !list.holds_value());

  let stopped = relinked(list.publish(stopped));
  assert_eq!(list.publish(stopped).break_value(), Some(Err(2)));
  assert_eq!(list.push(3), Err(3));
}

#[test]
fn a_take_leaves_the_mark_of_a_closed_list_alone() {
  let list = list_of([1]);
  drop(list.close());
  assert!(in_order(list.take()).is_empty());
  assert!(list.is_closed(), "a take opened a closed list");
  assert_eq!(list.push(2), Err(2));
  assert!(in_order(list.close()).is_empty(), "a second close gives nothing");
}

// The taker frees the node the stopped sender has seen, and the next node gets
// its address. The compare-and-set of the stopped sender then succeeds, and
// its node must lead to the new node and not to the freed one (Miri checks the
// access).
#[test]
fn a_sender_links_to_the_new_node_at_an_address_it_has_seen() {
  let mut reused = 0;
  for _ in 0..100 {
    let list = list_of([1]);
    let stopped = list.link(ListNode::new(2));
    drop(list.take());
    push_all(&list, [3]);
    match list.publish(stopped) {
      | ControlFlow::Break(outcome) => {
        assert_eq!(outcome, Ok(()));
        reused += 1;
      },
      | ControlFlow::Continue(stopped) => assert_eq!(list.publish(stopped).break_value(), Some(Ok(()))),
    }
    assert_eq!(in_order(list.take()), [3, 2]);
  }
  assert!(reused > 0, "no node got the address of a freed one");
}

struct CountsItsDrop(Arc<AtomicUsize>, bool);

impl Drop for CountsItsDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    assert!(!self.1, "a value that panics as it is dropped");
  }
}

#[test]
fn a_dropped_list_drops_every_value_once_even_when_one_panics() {
  let drops = Arc::new(AtomicUsize::new(0));
  let list = AtomicList::new();
  for index in 0..5 {
    assert!(list.push(CountsItsDrop(Arc::clone(&drops), index == 2)).is_ok());
  }
  assert_eq!(drops.load(Ordering::Relaxed), 0);
  assert!(panic::catch_unwind(panic::AssertUnwindSafe(|| drop(list))).is_err());
  assert_eq!(drops.load(Ordering::Relaxed), 5);
}
