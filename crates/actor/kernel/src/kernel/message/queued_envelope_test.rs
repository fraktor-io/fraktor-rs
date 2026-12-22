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

//! Where an envelope waits, and that its message comes out of the wait whole.

// The replay of specs/queued_envelope.qnt on this type (#95).
mod queued_envelope_mbt_test;

use alloc::string::String;
use core::any::Any;
use core::fmt::Debug;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;

use super::QueuedEnvelope;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::actor::Address;

fn sender() -> ActorRef {
  let root = RootActorPath::new(Address::new("fraktor", "queued-envelope-test"));
  next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary))
}

fn queued(message: Message, sender: &ActorRef) -> QueuedEnvelope {
  QueuedEnvelope::new(Envelope::without_recipient(message, sender.clone()))
}

fn message_of(queued: QueuedEnvelope) -> Message {
  queued.into_envelope().into_message().0
}

/// Whether `queued` waits in the place of its own message.
fn waits_in_its_message(queued: &QueuedEnvelope) -> bool {
  // SAFETY: `queued` owns the node, and nobody else uses it here.
  queued.node == unsafe { queued.node.as_ref() }.envelope.message().place().node()
}

fn waits_in_its_message_each_time_it_is_sent<M: Any + Send + Sync + Clone + Debug + PartialEq>(payload: M) {
  let sender = sender();
  let mut message = Message::new(payload.clone());
  for _ in 0..3 {
    let queued = queued(message, &sender);
    assert!(waits_in_its_message(&queued), "{payload:?}");
    let envelope = queued.into_envelope();
    let (recipient, sent, from) = envelope.into_parts();
    assert!(recipient.is_none() && from == sender, "{payload:?}");
    assert_eq!(sent.downcast_ref::<M>(), Some(&payload));
    message = sent;
  }
  assert_eq!(message.try_into_inner::<M>().ok(), Some(payload));
}

#[derive(Clone, Debug, PartialEq)]
#[repr(align(64))]
struct Aligned([u8; 3]);

#[test]
fn a_message_with_one_handle_carries_its_envelope_each_time_it_is_sent() {
  waits_in_its_message_each_time_it_is_sent(7_u32);
  waits_in_its_message_each_time_it_is_sent(());
  waits_in_its_message_each_time_it_is_sent(String::from("on the heap"));
  waits_in_its_message_each_time_it_is_sent(Aligned([1, 2, 3]));
}

#[test]
fn copies_of_a_message_wait_beside_it_and_the_last_one_inside() {
  let sender = sender();
  let message = Message::new(String::from("shared"));
  let copy = message.clone();
  let first = queued(message, &sender);
  let second = queued(copy, &sender);
  assert!(!waits_in_its_message(&first) && !waits_in_its_message(&second));

  drop(second);
  let message = message_of(first);
  assert_eq!(message.downcast_ref::<String>().map(String::as_str), Some("shared"));
  let last = queued(message, &sender);
  assert!(waits_in_its_message(&last), "the other handle is gone");
  assert_eq!(message_of(last).try_into_inner::<String>().ok().as_deref(), Some("shared"));
}

#[test]
fn an_attempt_to_take_the_payload_leaves_the_place_usable() {
  let sender = sender();
  let message = message_of(queued(Message::new(7_u32), &sender));
  let message = message.try_into_inner::<u64>().expect_err("the payload is a u32");
  let queued = queued(message, &sender);
  assert!(waits_in_its_message(&queued));
  assert_eq!(message_of(queued).try_into_inner::<u32>().ok(), Some(7));
}

#[test]
fn a_node_keeps_its_envelope_and_its_link_while_only_its_address_is_known() {
  let sender = sender();
  for copies in 0..2 {
    let message = Message::new(7_u32);
    let copies: alloc::vec::Vec<_> = (0..copies).map(|_| message.clone()).collect();
    let mut node = queued(message, &sender);
    node.set_link(QueuedEnvelope::ALIGNMENT);
    let address = node.into_address();
    assert_eq!(address % QueuedEnvelope::ALIGNMENT, 0);
    // SAFETY: `into_address` returned it just above.
    let node = unsafe { QueuedEnvelope::from_address(address) };
    assert_eq!((node.link(), waits_in_its_message(&node)), (QueuedEnvelope::ALIGNMENT, copies.is_empty()));
    assert_eq!(message_of(node).downcast_ref::<u32>(), Some(&7));
  }
}

struct CountsItsDrop(Arc<AtomicUsize>, bool);

impl Drop for CountsItsDrop {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    assert!(!self.1, "a payload that panics as it is dropped");
  }
}

#[test]
fn a_dropped_envelope_drops_a_message_without_another_handle_once() {
  let sender = sender();
  for (copied, panics) in [(false, false), (false, true), (true, false), (true, true)] {
    let drops = Arc::new(AtomicUsize::new(0));
    let message = Message::new(CountsItsDrop(Arc::clone(&drops), panics));
    let copy = copied.then(|| message.clone());
    let node = queued(message, &sender);
    assert_eq!((waits_in_its_message(&node), drops.load(Ordering::Relaxed)), (!copied, 0));

    let outcome = panic::catch_unwind(AssertUnwindSafe(|| drop(node)));
    assert_eq!((outcome.is_err(), drops.load(Ordering::Relaxed)), (panics && !copied, usize::from(!copied)));
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| drop(copy)));
    assert_eq!((outcome.is_err(), drops.load(Ordering::Relaxed)), (panics && copied, 1));
  }
}

// The other thread has used the place, and drops its copy at any moment
// around the send. Miri checks that no access to the place races with another.
#[test]
fn a_sender_does_not_wait_for_a_copy_that_another_thread_drops() {
  let sender = sender();
  for _ in 0..if cfg!(miri) { 4 } else { 500 } {
    let (hand_over, received) = mpsc::channel();
    thread::scope(|scope| {
      let sender = &sender;
      scope.spawn(move || {
        let message = message_of(queued(Message::new(7_u32), sender));
        let copy = message.clone();
        hand_over.send(message).expect("the other thread waits for it");
        assert_eq!(copy.downcast_ref::<u32>(), Some(&7));
      });
      let node = queued(received.recv().expect("the other thread sends it"), sender);
      assert_eq!(message_of(node).downcast_ref::<u32>(), Some(&7));
    });
  }
}
