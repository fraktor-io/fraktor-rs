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

use alloc::collections::VecDeque;
use core::mem;
use core::ops::ControlFlow;
use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::vec::Vec;

use super::LatestFirstEnvelopes;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message, QueuedEnvelope};
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::actor::Address;

type Taken = VecDeque<QueuedEnvelope>;

fn sender() -> ActorRef {
  let root = RootActorPath::new(Address::new("fraktor", "unbounded-queue-test"));
  next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary))
}

/// Which messages of a test have a copy. The envelope of a message without
/// one waits inside the message, and that of a copied one beside it.
#[derive(Clone, Copy, Debug)]
enum Copied {
  None,
  EverySecond,
  All,
}

struct Messages {
  copied: Copied,
  copies: Vec<Message>,
}

impl Messages {
  fn of_each_kind() -> [Self; 3] {
    [Copied::None, Copied::EverySecond, Copied::All].map(|copied| Self { copied, copies: Vec::new() })
  }

  fn envelope(&mut self, id: u32) -> Envelope {
    let message = Message::new(id);
    let copy = match self.copied {
      | Copied::None => false,
      | Copied::EverySecond => id % 2 == 0,
      | Copied::All => true,
    };
    self.copies.extend(copy.then(|| message.clone()));
    Envelope::without_recipient(message, sender())
  }

  fn queued(&mut self, id: u32) -> QueuedEnvelope {
    QueuedEnvelope::new(self.envelope(id))
  }

  fn push(&mut self, list: &LatestFirstEnvelopes, id: u32) {
    assert!(list.push(self.envelope(id)).is_ok(), "an open list takes every envelope");
  }
}

fn id(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

/// Reads the envelopes in `taken` by taking each out and putting it back.
fn ids(taken: &mut Taken) -> Vec<u32> {
  let envelopes: Vec<_> = mem::take(taken).into_iter().map(QueuedEnvelope::into_envelope).collect();
  let ids = envelopes.iter().map(id).collect();
  taken.extend(envelopes.into_iter().map(QueuedEnvelope::new));
  ids
}

fn relinked(step: ControlFlow<Result<(), Envelope>, QueuedEnvelope>) -> QueuedEnvelope {
  match step {
    | ControlFlow::Continue(node) => node,
    | ControlFlow::Break(outcome) => panic!("the push ended although the front had changed: {:?}", outcome.is_ok()),
  }
}

fn pushed(step: ControlFlow<Result<(), Envelope>, QueuedEnvelope>) -> bool {
  matches!(step, ControlFlow::Break(Ok(())))
}

#[test]
fn moves_envelopes_behind_the_ones_taken_before_in_the_order_they_came() {
  for mut messages in Messages::of_each_kind() {
    let list = LatestFirstEnvelopes::new();
    let mut taken = Taken::new();
    list.move_to(&mut taken);
    assert!(taken.is_empty() && !list.holds_envelope());
    let mut last = 0;
    for batch in 1..=4 {
      for _ in 0..batch {
        last += 1;
        messages.push(&list, last);
      }
      assert!(list.holds_envelope());
      list.move_to(&mut taken);
      assert!(!list.holds_envelope());
      assert_eq!(ids(&mut taken), (1..=last).collect::<Vec<_>>(), "{:?}", messages.copied);
    }
  }
}

#[test]
fn a_sender_stopped_on_its_way_holds_up_neither_senders_nor_the_consumer() {
  for mut messages in Messages::of_each_kind() {
    let list = LatestFirstEnvelopes::new();
    messages.push(&list, 1);
    let stopped = list.link(messages.queued(2));
    messages.push(&list, 3);
    let mut taken = Taken::new();
    list.move_to(&mut taken);
    assert_eq!(ids(&mut taken), [1, 3], "the envelope of the stopped sender is not on the list yet");

    let stopped = relinked(list.publish(stopped));
    assert!(pushed(list.publish(stopped)));
    messages.push(&list, 4);
    list.move_to(&mut taken);
    assert_eq!(ids(&mut taken), [1, 3, 2, 4], "{:?}", messages.copied);
  }
}

#[test]
fn a_close_passes_a_stopped_sender_and_hands_its_envelope_back() {
  for mut messages in Messages::of_each_kind() {
    let list = LatestFirstEnvelopes::new();
    messages.push(&list, 1);
    let stopped = list.link(messages.queued(2));
    let mut taken = Taken::new();
    list.close(&mut taken);
    assert_eq!(ids(&mut taken), [1]);

    let stopped = relinked(list.publish(stopped));
    let ControlFlow::Break(Err(refused)) = list.publish(stopped) else { panic!("a closed list took an envelope") };
    assert_eq!(id(&refused), 2);
    assert_eq!(list.push(messages.envelope(3)).map_err(|refused| id(&refused)), Err(3));

    list.move_to(&mut taken);
    assert!(list.is_closed(), "taking from a closed list opened it");
    list.close(&mut taken);
    assert_eq!(ids(&mut taken), [1], "{:?}", messages.copied);
  }
}

// The consumer takes the envelope that the stopped sender has seen at the
// front, and an actor sends its message on. The envelope of that send is at
// the same address. The compare-and-set of the stopped sender then succeeds,
// and its node must lead to the new envelope and not to the old one (Miri
// checks the access).
#[test]
fn a_sender_links_to_the_new_envelope_in_a_message_it_has_seen_before() {
  for mut messages in Messages::of_each_kind() {
    let list = LatestFirstEnvelopes::new();
    let message = Message::new(1_u32);
    assert!(list.push(Envelope::without_recipient(message, sender())).is_ok());
    let stopped = list.link(messages.queued(2));
    let mut taken = Taken::new();
    list.move_to(&mut taken);
    let (message, _) = taken.pop_front().expect("the envelope at the front").into_envelope().into_message();
    assert!(list.push(Envelope::without_recipient(message, sender())).is_ok());
    assert!(pushed(list.publish(stopped)), "the front is at the address that the sender has seen");
    list.move_to(&mut taken);
    assert_eq!(ids(&mut taken), [1, 2], "{:?}", messages.copied);
  }
}

// The same with an envelope beside its message: the consumer frees its box,
// and the next box may get the address.
#[test]
fn a_sender_links_to_the_new_box_at_an_address_it_has_seen() {
  let mut reused = 0;
  for _ in 0..100 {
    let mut messages = Messages { copied: Copied::All, copies: Vec::new() };
    let list = LatestFirstEnvelopes::new();
    messages.push(&list, 1);
    let stopped = list.link(messages.queued(2));
    let mut taken = Taken::new();
    list.move_to(&mut taken);
    let next = messages.envelope(3);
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
    assert_eq!(ids(&mut taken), [3, 2]);
  }
  assert!(reused > 0, "no box got the address of a freed one");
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
  let mut copies = Vec::new();
  for index in 0..8 {
    let message = Message::new(CountsItsDrop(Arc::clone(&drops), index == 2));
    copies.extend((index % 2 == 1).then(|| message.clone()));
    assert!(list.push(Envelope::without_recipient(message, sender())).is_ok());
  }
  assert_eq!(drops.load(Ordering::Relaxed), 0);
  assert!(panic::catch_unwind(panic::AssertUnwindSafe(|| drop(list))).is_err());
  assert_eq!(drops.load(Ordering::Relaxed), 4, "the list had the only handle on these");
  drop(copies);
  assert_eq!(drops.load(Ordering::Relaxed), 8);
}
