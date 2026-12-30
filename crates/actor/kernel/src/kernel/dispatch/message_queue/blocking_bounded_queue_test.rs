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

//! The wait of a sender on a full [`BlockingBoundedQueue`], on the test host's
//! clock and signals, with the sender on a thread of its own.

use crate::kernel::tests::dilated;
use std::boxed::Box;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_port::WakeSignal;

use super::{BlockingBoundedQueue, RoomSignal};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::dispatch_settings::PushTimeout;
use alloc::vec;
const LONG: Duration = Duration::from_secs(30);
const SETTLE: Duration = Duration::from_millis(50);

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "blocking-bounded-queue"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn full_queue(push_time_out: Duration) -> Arc<BlockingBoundedQueue> {
  let queue = Arc::new(BlockingBoundedQueue::new(1, push_time_out, &SpinLockFactory));
  assert!(queue.enqueue(envelope(1)).is_ok(), "the first envelope fits");
  queue
}

// Waits on `queue` on a thread of its own, as the mailbox does: again after
// each wake-up while the queue is full, until there is room or the time is up.
fn wait_in_thread(queue: &Arc<BlockingBoundedQueue>) -> thread::JoinHandle<(bool, Duration)> {
  let queue = Arc::clone(queue);
  thread::spawn(move || {
    let started = Instant::now();
    let mut spent = Duration::ZERO;
    let room = loop {
      if !queue.wait_for_room(&mut spent) {
        break false;
      }
      if queue.number_of_messages() < 1 {
        break true;
      }
    };
    (room, started.elapsed())
  })
}

#[test]
fn a_full_queue_refuses_an_envelope_without_waiting() {
  let queue = full_queue(LONG);
  assert!(queue.enqueue(envelope(2)).is_err());
  assert_eq!(queue.number_of_messages(), 1);
}

#[test]
fn a_waiting_sender_wakes_when_a_dequeue_makes_room() {
  let queue = full_queue(LONG);
  let waiter = wait_in_thread(&queue);
  thread::sleep(dilated(SETTLE));
  assert!(queue.dequeue().is_some());
  let (room, took) = waiter.join().expect("the waiter returns");
  assert!(room, "the waiter found room");
  assert!(took < LONG / 2, "the dequeue woke the waiter, it took {took:?}");
}

#[test]
fn a_waiting_sender_wakes_when_a_closing_mailbox_wakes_the_drained_queue() {
  let queue = full_queue(LONG);
  let waiter = wait_in_thread(&queue);
  thread::sleep(dilated(SETTLE));
  assert_eq!(queue.drain().len(), 1);
  queue.wake_waiting_senders();
  let (room, took) = waiter.join().expect("the waiter returns");
  assert!(room);
  assert!(took < LONG / 2, "the drain woke the waiter, it took {took:?}");
}

#[test]
fn a_waiting_sender_gives_up_once_its_push_time_out_has_passed() {
  let push_time_out = Duration::from_millis(100);
  let queue = full_queue(push_time_out);
  let (room, took) = wait_in_thread(&queue).join().expect("the waiter returns");
  assert!(!room, "the queue stayed full");
  assert!(took >= push_time_out, "the waiter waited out its push time-out, it took {took:?}");
}

#[test]
fn a_sender_whose_time_is_up_still_takes_room_it_finds() {
  let queue = full_queue(Duration::from_millis(10));
  assert!(queue.dequeue().is_some());
  let mut spent = Duration::from_secs(1);
  assert!(queue.wait_for_room(&mut spent), "room comes before the time-out");
}

#[test]
fn a_push_time_out_of_zero_never_waits() {
  let queue = full_queue(Duration::ZERO);
  let mut spent = Duration::ZERO;
  let started = Instant::now();
  assert!(!queue.wait_for_room(&mut spent));
  assert!(started.elapsed() < dilated(LONG) / 2);
}

/// A signal that records whether it was raised.
struct Recorded(Arc<AtomicBool>);

impl WakeSignal for Recorded {
  fn notify(&self) {
    self.0.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    self.0.swap(false, Ordering::SeqCst)
  }
}

// Two senders registered on a full queue, each with a signal of its own.
fn two_waiting(queue: &BlockingBoundedQueue) -> [Arc<AtomicBool>; 2] {
  [(), ()].map(|()| {
    let raised = Arc::new(AtomicBool::new(false));
    let signal: RoomSignal = Arc::new(Box::new(Recorded(Arc::clone(&raised))));
    assert!(queue.wait_on(&signal), "a full queue puts the sender among its waiters");
    raised
  })
}

fn raised(signals: &[Arc<AtomicBool>; 2]) -> [bool; 2] {
  signals.each_ref().map(|raised| raised.load(Ordering::SeqCst))
}

#[test]
fn a_dequeue_that_takes_an_envelope_wakes_every_waiting_sender() {
  let queue = full_queue(LONG);
  let signals = two_waiting(&queue);
  assert!(queue.dequeue().is_some());
  assert_eq!(raised(&signals), [true, true]);
}

#[test]
fn a_drain_wakes_nobody_until_the_mailbox_wakes_the_waiting_senders() {
  let queue = full_queue(LONG);
  let signals = two_waiting(&queue);
  assert_eq!(queue.drain().len(), 1);
  assert_eq!(raised(&signals), [false, false], "the drain runs inside the gate and raises no signal");
  queue.wake_waiting_senders();
  assert_eq!(raised(&signals), [true, true]);
}

#[test]
fn a_sender_that_finds_room_is_not_put_among_the_waiters() {
  let queue = BlockingBoundedQueue::new(1, LONG, &SpinLockFactory);
  let signal: RoomSignal = Arc::new(Box::new(Recorded(Arc::new(AtomicBool::new(false)))));
  assert!(!queue.wait_on(&signal));
}

#[test]
fn a_queue_of_capacity_zero_never_waits() {
  let queue = BlockingBoundedQueue::new(0, dilated(LONG), &SpinLockFactory);
  assert!(queue.enqueue(envelope(1)).is_err());
  let mut spent = Duration::ZERO;
  let started = Instant::now();
  assert!(!queue.wait_for_room(&mut spent), "a queue of capacity 0 never has room");
  assert!(started.elapsed() < dilated(LONG) / 2);
}

#[test]
fn infinite_push_timeout_waits_until_woken_even_after_long_spent() {
  let queue = Arc::new(BlockingBoundedQueue::with_push_timeout(1, PushTimeout::INFINITE, &SpinLockFactory));
  assert!(queue.enqueue(envelope(1)).is_ok());
  let waiter = {
    let queue = Arc::clone(&queue);
    thread::spawn(move || {
      let mut spent = Duration::from_secs(3600);
      queue.wait_for_room(&mut spent)
    })
  };
  thread::sleep(dilated(Duration::from_millis(30)));
  assert!(queue.dequeue().is_some());
  assert!(waiter.join().expect("waiter finished"), "infinite timeout retries once woken");
}

#[test]
fn enqueue_first_prepends_in_order_and_returns_overflow_oldest_first() {
  let queue = BlockingBoundedQueue::new(2, LONG, &SpinLockFactory);
  assert!(queue.enqueue(envelope(10)).is_ok());
  let overflow = queue.enqueue_first(vec![envelope(1), envelope(2)]).expect_err("capacity 2 overflows oldest");
  assert_eq!(overflow.len(), 1);
  assert_eq!(overflow[0].message().downcast_ref::<u32>().copied(), Some(1));
  assert_eq!(queue.dequeue().and_then(|e| e.message().downcast_ref::<u32>().copied()), Some(2));
  assert_eq!(queue.dequeue().and_then(|e| e.message().downcast_ref::<u32>().copied()), Some(10));
}
