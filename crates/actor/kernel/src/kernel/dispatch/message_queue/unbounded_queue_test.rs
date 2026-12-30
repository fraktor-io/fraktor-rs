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

//! What the consumer of an unbounded queue holds. The list that its senders
//! share has its own tests in `sync/atomic_list_test.rs`.

// The replay of specs/unbounded_queue.qnt on the queue and its list (#95).
mod unbounded_queue_mbt_test;

use std::vec::Vec;

use super::{EnvelopeNode, UnboundedQueue};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_domain::actor::Address;

fn envelope(id: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "unbounded-queue-test"));
  Envelope::without_recipient(
    Message::new(id),
    next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring())),
  )
}

fn id(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

fn ids_with_the_consumer(queue: &UnboundedQueue) -> Vec<u32> {
  queue.outgoing.with(|outgoing| outgoing.iter().map(|node| id(&node.value)).collect())
}

#[test]
fn moves_envelopes_behind_the_ones_taken_before_in_the_order_they_came() {
  let queue = UnboundedQueue::new(&SpinLockFactory);
  let mut last = 0;
  for batch in 1..=4 {
    for _ in 0..batch {
      last += 1;
      assert!(queue.enqueue(envelope(last)).is_ok(), "an open queue takes every envelope");
    }
    assert!(queue.incoming.holds_value());
    assert_eq!(queue.number_of_messages(), last as usize);
    assert!(!queue.incoming.holds_value());
    assert_eq!(ids_with_the_consumer(&queue), (1..=last).collect::<Vec<_>>());
  }
}
