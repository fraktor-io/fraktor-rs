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

use alloc::boxed::Box;
use core::{num::NonZeroUsize, time::Duration};

use fraktor_actor_port::{ConditionTicket, QueueCondition, QueueConditionFactory};

use super::BoundedPriorityQueue;
use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::next_actor_ref,
  dispatch::message_queue::{MessagePriority, MessageQueue},
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_domain::actor::Address;

// Conditions for a queue whose test never waits.
struct NeverWaits;

impl QueueCondition for NeverWaits {
  fn enroll(&self) -> ConditionTicket {
    ConditionTicket::new(0)
  }

  fn await_signal(&self, _ticket: ConditionTicket) {
    panic!("this test never waits");
  }

  fn await_signal_for(&self, _ticket: ConditionTicket, _timeout: Duration) -> Duration {
    panic!("this test never waits");
  }

  fn signal(&self) {}

  fn signal_all(&self) {}
}

struct NeverWaitsFactory;

impl QueueConditionFactory for NeverWaitsFactory {
  fn new_condition(&self) -> Box<dyn QueueCondition> {
    Box::new(NeverWaits)
  }
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "bounded-priority-queue"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn same_priority(_message: &Message) -> MessagePriority {
  MessagePriority::new(0)
}

// `BoundedBlockingQueue.offer(e, timeout)` checks the size before the time
// left (`BoundedBlockingQueue.scala:99-113`): a sender whose time is up still
// takes room it finds.
#[test]
fn a_sender_whose_time_is_up_still_takes_room_it_finds() {
  let push_time_out = Duration::from_millis(10);
  let queue =
    BoundedPriorityQueue::new(same_priority, NonZeroUsize::MIN, push_time_out, &SpinLockFactory, &NeverWaitsFactory);
  assert!(queue.enqueue(envelope(1)).is_ok());
  let refused = queue.enqueue(envelope(2)).expect_err("the queue is full");
  assert!(queue.dequeue().is_some());
  let mut spent = push_time_out;
  assert!(queue.wait_for_room(&mut spent), "room comes before the time-out");
  assert!(queue.enqueue(refused).is_ok());
}

#[test]
fn a_sender_whose_time_is_up_gives_up_on_a_full_queue() {
  let push_time_out = Duration::from_millis(10);
  let queue =
    BoundedPriorityQueue::new(same_priority, NonZeroUsize::MIN, push_time_out, &SpinLockFactory, &NeverWaitsFactory);
  assert!(queue.enqueue(envelope(1)).is_ok());
  let mut spent = push_time_out;
  assert!(!queue.wait_for_room(&mut spent), "a full queue and no time left: the sender gives up");
}

#[test]
fn a_zero_push_time_out_takes_room_and_never_waits() {
  let queue =
    BoundedPriorityQueue::new(same_priority, NonZeroUsize::MIN, Duration::ZERO, &SpinLockFactory, &NeverWaitsFactory);
  let mut spent = Duration::ZERO;
  assert!(queue.wait_for_room(&mut spent), "an empty queue has room");
  assert!(queue.enqueue(envelope(1)).is_ok());
  assert!(!queue.wait_for_room(&mut spent), "a full queue with a zero push time-out does not wait");
}
