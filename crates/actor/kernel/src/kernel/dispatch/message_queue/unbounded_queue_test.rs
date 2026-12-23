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

//! The list of an unbounded queue, with a sender stopped between the two steps
//! of its push while the rest goes on.

// The replay of specs/unbounded_queue.qnt on the queue and this list (#95).
mod unbounded_queue_mbt_test;

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use core::ops::ControlFlow;
use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::vec::Vec;

use super::{EnvelopeNode, LatestFirstEnvelopes};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::actor::Address;

type Taken = VecDeque<Box<EnvelopeNode>>;

fn envelope_of(message: Message) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "unbounded-queue-test"));
  Envelope::without_recipient(message, next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary)))
}

fn envelope(id: u32) -> Envelope {
  envelope_of(Message::new(id))
}

fn id(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

fn ids(taken: &Taken) -> Vec<u32> {
  taken.iter().map(|node| id(&node.envelope)).collect()
}

fn push(list: &LatestFirstEnvelopes, id: u32) {
  assert!(list.push(envelope(id)).is_ok(), "an open list takes every envelope");
}

fn relinked(step: ControlFlow<Result<(), Envelope>, Box<EnvelopeNode>>) -> Box<EnvelopeNode> {
  match step {
    | ControlFlow::Continue(node) => node,
    | ControlFlow::Break(outcome) => panic!("the push ended although the front had changed: {:?}", outcome.is_ok()),
  }
}

fn pushed(step: ControlFlow<Result<(), Envelope>, Box<EnvelopeNode>>) -> bool {
  matches!(step, ControlFlow::Break(Ok(())))
}

#[test]
fn moves_envelopes_behind_the_ones_taken_before_in_the_order_they_came() {
  let list = LatestFirstEnvelopes::new();
  let mut taken = Taken::new();
  list.move_to(&mut taken);
  assert!(taken.is_empty() && !list.holds_envelope());
  let mut last = 0;
  for batch in 1..=4 {
    for _ in 0..batch {
      last += 1;
      push(&list, last);
    }
    assert!(list.holds_envelope());
    list.move_to(&mut taken);
    assert!(!list.holds_envelope());
    assert_eq!(ids(&taken), (1..=last).collect::<Vec<_>>());
  }
}

#[test]
fn a_sender_stopped_on_its_way_holds_up_neither_senders_nor_the_consumer() {
  let list = LatestFirstEnvelopes::new();
  push(&list, 1);
  let stopped = list.link(EnvelopeNode::new(envelope(2)));
  push(&list, 3);
  let mut taken = Taken::new();
  list.move_to(&mut taken);
  assert_eq!(ids(&taken), [1, 3], "the envelope of the stopped sender is not on the list yet");

  let stopped = relinked(list.publish(stopped));
  assert!(pushed(list.publish(stopped)));
  push(&list, 4);
  list.move_to(&mut taken);
  assert_eq!(ids(&taken), [1, 3, 2, 4]);
}

#[test]
fn a_close_passes_a_stopped_sender_and_hands_its_envelope_back() {
  let list = LatestFirstEnvelopes::new();
  push(&list, 1);
  let stopped = list.link(EnvelopeNode::new(envelope(2)));
  let mut taken = Taken::new();
  list.close(&mut taken);
  assert_eq!(ids(&taken), [1]);

  let stopped = relinked(list.publish(stopped));
  let ControlFlow::Break(Err(refused)) = list.publish(stopped) else { panic!("a closed list took an envelope") };
  assert_eq!(id(&refused), 2);
  assert_eq!(list.push(envelope(3)).map_err(|refused| id(&refused)), Err(3));

  list.move_to(&mut taken);
  assert!(list.is_closed(), "taking from a closed list opened it");
  list.close(&mut taken);
  assert_eq!(ids(&taken), [1]);
}

// The consumer frees the node the stopped sender has seen, and the next node
// gets its address. The compare-and-set of the stopped sender then succeeds,
// and its node must lead to the new node and not to the freed one (Miri
// checks the access).
#[test]
fn a_sender_links_to_the_new_node_at_an_address_it_has_seen() {
  let mut reused = 0;
  for _ in 0..100 {
    let list = LatestFirstEnvelopes::new();
    push(&list, 1);
    let stopped = list.link(EnvelopeNode::new(envelope(2)));
    let mut taken = Taken::new();
    list.move_to(&mut taken);
    let next = envelope(3);
    taken.clear();
    assert!(list.push(next).is_ok());
    match list.publish(stopped) {
      | ControlFlow::Break(outcome) => {
        assert!(outcome.is_ok());
        reused += 1;
      },
      | ControlFlow::Continue(stopped) => assert!(pushed(list.publish(stopped))),
    }
    list.move_to(&mut taken);
    assert_eq!(ids(&taken), [3, 2]);
  }
  assert!(reused > 0, "no node got the address of a freed one");
}

struct CountsItsDrop(Arc<AtomicUsize>, bool);

impl Drop for CountsItsDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    assert!(!self.1, "a payload that panics as it is dropped");
  }
}

#[test]
fn a_dropped_list_drops_every_envelope_once_even_when_one_panics() {
  let drops = Arc::new(AtomicUsize::new(0));
  let list = LatestFirstEnvelopes::new();
  for index in 0..5 {
    let payload = CountsItsDrop(Arc::clone(&drops), index == 2);
    assert!(list.push(envelope_of(Message::new(payload))).is_ok());
  }
  assert_eq!(drops.load(Ordering::Relaxed), 0);
  assert!(panic::catch_unwind(panic::AssertUnwindSafe(|| drop(list))).is_err());
  assert_eq!(drops.load(Ordering::Relaxed), 5);
}
