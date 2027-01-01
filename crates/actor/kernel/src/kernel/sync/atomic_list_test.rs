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

//! The list that senders share, with a sender or a put-back stopped between
//! its two steps while the rest goes on.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use core::fmt::Debug;
use core::mem;
use core::ops::ControlFlow;
use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::vec::Vec;

use super::{AtomicList, EarliestFirst, LatestFirst, ListNode};
use crate::kernel::sync::Arc;

mod system_message_list_spec_test;

type Pushed = ControlFlow<Result<(), u32>, Box<ListNode<u32>>>;
type PutBack = ControlFlow<Result<(), EarliestFirst<u32>>, EarliestFirst<u32>>;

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
  taken.reversed().collect()
}

fn relinked(step: Pushed) -> Box<ListNode<u32>> {
  match step {
    | ControlFlow::Continue(node) => node,
    | ControlFlow::Break(outcome) => panic!("the push ended although the front had changed: {outcome:?}"),
  }
}

fn came_between(step: PutBack) -> EarliestFirst<u32> {
  match step {
    | ControlFlow::Continue(rest) => rest,
    | ControlFlow::Break(outcome) => {
      panic!("the put-back ended although a value had come: {:?}", outcome.map_err(Vec::from_iter))
    },
  }
}

/// Takes the first value off `rest`, as a run that handles it does.
fn without_first<T: Debug + PartialEq>(mut rest: EarliestFirst<T>, first: &T) -> EarliestFirst<T> {
  assert_eq!(rest.next().as_ref(), Some(first));
  rest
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

#[test]
fn a_put_back_goes_ahead_of_what_has_come_since() {
  let list = list_of(1..=4);
  let rest = without_first(list.take().reversed(), &1);
  push_all(&list, [5, 6]);
  assert!(list.put_back(rest).is_ok());
  push_all(&list, [7]);
  assert_eq!(in_order(list.take()), [2, 3, 4, 5, 6, 7]);
}

#[test]
fn a_value_that_has_been_on_no_list_can_go_ahead_of_all() {
  let list = list_of([2, 3]);
  assert!(list.put_back(EarliestFirst::one(1)).is_ok());
  push_all(&list, [4]);
  assert_eq!(in_order(list.take()), [1, 2, 3, 4]);

  drop(list.close());
  assert_eq!(list.put_back(EarliestFirst::one(5)).map_err(Vec::from_iter), Err(Vec::from([5])));
}

#[test]
fn a_value_that_comes_between_the_steps_of_a_put_back_goes_behind_the_rest() {
  let list = list_of(1..=3);
  let rest = without_first(list.take().reversed(), &1);
  push_all(&list, [4]);
  let rest = list.gather(rest);
  push_all(&list, [5]);
  let rest = came_between(list.publish_rest(rest));
  let rest = list.gather(rest);
  assert!(matches!(list.publish_rest(rest), ControlFlow::Break(Ok(()))));
  assert_eq!(in_order(list.take()), [2, 3, 4, 5]);
}

#[test]
fn a_closed_list_hands_a_put_back_what_it_has_gathered() {
  let list = list_of(1..=3);
  let rest = without_first(list.take().reversed(), &1);
  push_all(&list, [4]);
  let rest = list.gather(rest);
  push_all(&list, [5]);
  assert_eq!(in_order(list.close()), [5], "the close takes what the put-back has not");
  let ControlFlow::Break(Err(rest)) = list.publish_rest(rest) else { panic!("a closed list took the rest back") };
  assert_eq!(rest.collect::<Vec<_>>(), [2, 3, 4]);

  let late = list_of([6]).take().reversed();
  assert_eq!(list.put_back(late).map_err(Vec::from_iter), Err(Vec::from([6])));
  assert!(list.is_closed(), "a put-back opened a closed list");
}

// The run that puts a rest back writes its links, and the next run reads them,
// on another thread if it comes to that (Miri checks the order).
#[test]
fn a_rest_put_back_on_one_thread_is_whole_on_another() {
  let list = Arc::new(list_of(1..=3));
  let rest = without_first(list.take().reversed(), &1);
  let next_run = {
    let list = Arc::clone(&list);
    thread::spawn(move || loop {
      let taken = in_order(list.take());
      if !taken.is_empty() {
        return taken;
      }
      thread::yield_now();
    })
  };
  assert!(list.put_back(rest).is_ok());
  assert_eq!(next_run.join().expect("the next run ends"), [2, 3]);
}

// Every sequence of eight steps hands the values out as a plain double-ended
// queue does. A value comes, a run takes the next one, or a run that stops
// puts back what it still holds.
#[test]
fn it_keeps_the_order_of_a_double_ended_queue() {
  const STEPS: u32 = 8;
  const KINDS: u32 = 3;

  for sequence in 0..KINDS.pow(STEPS) {
    let (list, mut held, mut plain) = (AtomicList::new(), EarliestFirst::default(), VecDeque::new());
    for step in 0..STEPS {
      match sequence / KINDS.pow(step) % KINDS {
        | 0 => {
          push_all(&list, [step]);
          plain.push_back(step);
        },
        | 1 => {
          if held.is_empty() {
            held = list.take().reversed();
          }
          assert_eq!(held.next(), plain.pop_front(), "sequence {sequence}, step {step}");
        },
        | _ => assert!(list.put_back(mem::take(&mut held)).is_ok()),
      }
    }
    let left: Vec<u32> = held.chain(list.close().reversed()).collect();
    assert_eq!(left, Vec::from(plain), "sequence {sequence}");
  }
}

struct CountsItsDrop(Arc<AtomicUsize>, bool);

impl Drop for CountsItsDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    assert!(!self.1, "a value that panics as it is dropped");
  }
}

#[test]
fn a_dropped_list_drops_every_value_once_and_keeps_their_panics_inside() {
  let drops = Arc::new(AtomicUsize::new(0));
  let list = AtomicList::new();
  for index in 0..5 {
    assert!(list.push(CountsItsDrop(Arc::clone(&drops), index > 2)).is_ok());
  }
  assert_eq!(drops.load(Ordering::Relaxed), 0);
  assert!(panic::catch_unwind(panic::AssertUnwindSafe(|| drop(list))).is_ok());
  assert_eq!(drops.load(Ordering::Relaxed), 5);
}
