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

//! The default queue of a mailbox that shares it with nobody (#2416): what its two halves
//! promise, and what becomes of the buffer when the mailbox closes. Each access is tried
//! under loom in `tools/kernel-loom-tests/src/own_queue.rs`.

use core::cell::RefCell;
use core::iter;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Mutex;
use std::vec::Vec;

use super::super::{OwnConsumer, OwnQueue};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::mailbox::{AcquireCell, Mailbox, MailboxCell, Next};
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, Weak};
use fraktor_actor_domain::actor::Address;

mod own_queue_mbt_test;

// The compiler keeps two runs from using one consumer at once, because a dequeue borrows
// it alone.
const _: fn(&mut OwnConsumer) -> Option<Envelope> = OwnConsumer::dequeue;

// `NotImplemented<_>::check` has one meaning only while the type does not implement the
// trait, so this module compiles only then.
trait NotImplemented<Marker> {
  fn check() {}
}
struct Implements;
struct IsClone<T>(T);
struct IsMessageQueue<T>(T);
impl<T> NotImplemented<()> for IsClone<T> {}
impl<T: Clone> NotImplemented<Implements> for IsClone<T> {}
impl<T> NotImplemented<()> for IsMessageQueue<T> {}
impl<T: MessageQueue> NotImplemented<Implements> for IsMessageQueue<T> {}
const _: fn() = <IsClone<OwnConsumer> as NotImplemented<_>>::check;
const _: fn() = <IsMessageQueue<OwnQueue> as NotImplemented<_>>::check;

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "own-queue-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

fn numbers(envelopes: Vec<Envelope>) -> Vec<u32> {
  envelopes.iter().map(number).collect()
}

fn send(queue: &OwnQueue, values: &[u32]) {
  for value in values {
    assert!(queue.enqueue(envelope(*value)).is_ok(), "the queue is open");
  }
}

fn put_first(queue: &OwnQueue, values: &[u32]) {
  assert!(queue.enqueue_first(values.iter().map(|value| envelope(*value)).collect()).is_ok(), "the queue is open");
}

#[test]
fn a_queue_has_one_consumer() {
  let queue = OwnQueue::new(true);

  assert!(queue.take_consumer().is_some());
  assert!(queue.take_consumer().is_none());
}

#[test]
fn envelopes_come_out_in_the_order_they_were_sent() {
  let queue = OwnQueue::new(true);
  let mut consumer = queue.take_consumer().expect("the first consumer");

  send(&queue, &[1, 2, 3]);
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (true, 3));
  assert_eq!(consumer.dequeue().as_ref().map(number), Some(1));
  send(&queue, &[4]);
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (true, 3));

  let rest: Vec<u32> = iter::from_fn(|| consumer.dequeue()).map(|envelope| number(&envelope)).collect();
  assert_eq!(rest, [2, 3, 4]);
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (false, 0));
}

#[test]
fn what_is_put_first_goes_ahead_of_the_buffer_and_of_what_was_put_first_before() {
  let queue = OwnQueue::new(true);
  let mut consumer = queue.take_consumer().expect("the first consumer");
  send(&queue, &[1, 2]);
  assert_eq!(consumer.dequeue().as_ref().map(number), Some(1));

  put_first(&queue, &[10, 11]);
  put_first(&queue, &[]);
  put_first(&queue, &[20, 21]);
  send(&queue, &[3]);
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (true, 6));

  let rest: Vec<u32> = iter::from_fn(|| consumer.dequeue()).map(|envelope| number(&envelope)).collect();
  assert_eq!(rest, [20, 21, 10, 11, 2, 3]);
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (false, 0));
}

#[test]
fn a_close_with_the_consumer_returns_everything_in_the_order_of_a_dequeue() {
  let queue = OwnQueue::new(true);
  let mut consumer = queue.take_consumer().expect("the first consumer");
  send(&queue, &[1, 2, 3]);
  assert_eq!(consumer.dequeue().as_ref().map(number), Some(1));
  put_first(&queue, &[10, 11]);
  put_first(&queue, &[20]);
  send(&queue, &[4]);

  assert_eq!(numbers(queue.close(Some(consumer.into()))), [20, 10, 11, 2, 3, 4]);
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (false, 0));
}

#[test]
fn a_closed_queue_hands_envelopes_back_and_counts_none() {
  let queue = OwnQueue::new(true);
  let mut consumer = queue.take_consumer().expect("the first consumer");
  send(&queue, &[1, 2]);
  assert_eq!(consumer.dequeue().as_ref().map(number), Some(1));

  assert!(queue.close(None).is_empty(), "the consumer has the last envelope");
  assert_eq!((queue.has_messages(), queue.number_of_messages()), (false, 0));
  assert_eq!(queue.enqueue(envelope(3)).err().as_ref().map(number), Some(3));
  assert_eq!(queue.enqueue_first(Vec::from([envelope(4), envelope(5)])).err().map(numbers), Some(Vec::from([4, 5])));
  assert!(queue.enqueue_first(Vec::new()).is_err(), "even nothing cannot go first on a closed queue");
  assert_eq!(numbers(consumer.into_rest()), [2]);
}

#[test]
fn a_queue_that_is_no_deque_hands_back_what_should_go_first() {
  let queue = OwnQueue::new(false);
  send(&queue, &[1]);

  assert_eq!(queue.enqueue_first(Vec::from([envelope(2)])).err().map(numbers), Some(Vec::from([2])));
  assert_eq!(queue.number_of_messages(), 1);
}

/// What an actor does with its own mailbox while it handles a message.
type OnMessage = fn(&Mailbox<Actor>) -> Vec<Envelope>;

/// An actor that notes what it handles, and what goes to dead letters.
struct Actor {
  handled: Arc<Mutex<Vec<u32>>>,
  dead: Arc<Mutex<Vec<u32>>>,
  on_message: OnMessage,
  on_system: OnMessage,
}

impl MailboxCell for Actor {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.handled.lock().unwrap().push(number(&envelope));
    let drained = (self.on_message)(mailbox);
    self.dead.lock().unwrap().extend(numbers(drained));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), mailbox: &Mailbox<Self>, _message: SystemMessage) {
    let drained = (self.on_system)(mailbox);
    self.dead.lock().unwrap().extend(numbers(drained));
  }

  fn route_closed_messages(&mut self, _mailbox: &Mailbox<Self>, rest: Vec<Envelope>) {
    self.dead.lock().unwrap().extend(numbers(rest));
  }
}

struct Fixture {
  mailbox: Arc<Mailbox<Actor>>,
  handled: Arc<Mutex<Vec<u32>>>,
  dead: Arc<Mutex<Vec<u32>>>,
}

impl Fixture {
  fn new(throughput: u32, on_message: OnMessage, on_system: OnMessage) -> Self {
    let (handled, dead) = (Arc::<Mutex<Vec<u32>>>::default(), Arc::<Mutex<Vec<u32>>>::default());
    let refused = Arc::clone(&dead);
    let mailbox = Mailbox::for_actor_with_own_queue(
      OwnQueue::new(true),
      RunLimits::new(Throughput::new(throughput)),
      Weak::new(),
      Arc::new(move |envelope: Envelope, _| refused.lock().unwrap().push(number(&envelope))),
    );
    mailbox.install_cell(Actor { handled: Arc::clone(&handled), dead: Arc::clone(&dead), on_message, on_system });
    Self { mailbox: Arc::new(mailbox), handled, dead }
  }

  fn send(&self, values: &[u32]) {
    for value in values {
      assert!(self.mailbox.enqueue(envelope(*value)).is_ok(), "the mailbox is open");
    }
  }

  fn system_send(&self) {
    let sent = self.mailbox.system_enqueue(SystemMessage::Suspend);
    assert!(sent.is_ok(), "the mailbox is open");
  }

  fn run(&self) {
    let run = Mailbox::try_schedule(&self.mailbox).expect("a message waits");
    drop(run.run(&mut (), None));
  }

  fn seen(&self) -> (Vec<u32>, Vec<u32>) {
    (self.handled.lock().unwrap().clone(), self.dead.lock().unwrap().clone())
  }
}

fn nothing(_mailbox: &Mailbox<Actor>) -> Vec<Envelope> {
  Vec::new()
}

fn close(mailbox: &Mailbox<Actor>) -> Vec<Envelope> {
  mailbox.close().messages.into_iter().collect()
}

#[test]
fn a_run_hands_out_what_its_throughput_allows_and_leaves_the_rest_to_the_next() {
  let fixture = Fixture::new(2, nothing, nothing);
  fixture.send(&[1, 2, 3]);

  fixture.run();
  assert_eq!(fixture.seen(), (Vec::from([1, 2]), Vec::new()));
  assert_eq!((fixture.mailbox.has_messages(), fixture.mailbox.number_of_messages()), (true, 1));
}

#[test]
fn an_actor_that_stops_itself_leaves_its_queue_in_order() {
  let fixture = Fixture::new(1, nothing, |mailbox| {
    assert!(mailbox.enqueue_first(Vec::from([envelope(10), envelope(11)])).is_ok(), "the mailbox is open");
    close(mailbox)
  });
  fixture.send(&[1, 2, 3]);
  fixture.run();
  fixture.send(&[4]);
  fixture.system_send();

  fixture.mailbox.set_as_idle();
  fixture.run();
  assert_eq!(fixture.seen(), (Vec::from([1]), Vec::from([10, 11, 2, 3, 4])));
}

#[test]
fn a_run_takes_the_consumer_back_after_its_system_messages() {
  let fixture = Fixture::new(5, nothing, nothing);
  fixture.system_send();
  fixture.send(&[1, 2]);
  fixture.run();

  assert_eq!(fixture.seen(), (Vec::from([1, 2]), Vec::new()));
}

#[test]
fn a_run_whose_system_message_unwinds_keeps_the_buffer() {
  let fixture = Fixture::new(1, nothing, |_| panic!("boom"));
  fixture.send(&[1, 2]);
  fixture.run();
  fixture.system_send();
  fixture.mailbox.set_as_idle();

  assert!(catch_unwind(AssertUnwindSafe(|| fixture.run())).is_err());
  assert_eq!(numbers(close(&fixture.mailbox)), [2]);
}

#[test]
fn a_run_brings_its_buffer_to_dead_letters_when_somebody_else_closes_the_mailbox() {
  // The close comes while the actor handles a normal message, so the run has the consumer
  // as it has when another thread closes the mailbox.
  let fixture = Fixture::new(5, close, nothing);
  fixture.send(&[1, 2, 3]);

  fixture.run();
  assert_eq!(fixture.seen(), (Vec::from([1]), Vec::from([2, 3])));
  assert!(!fixture.mailbox.has_messages());
}

#[test]
fn a_borrower_brings_the_buffer_to_dead_letters_when_the_mailbox_closes() {
  let fixture = Fixture::new(1, nothing, nothing);
  fixture.send(&[1, 2, 3]);
  fixture.run();

  let drained = RefCell::new(Vec::new());
  let borrowed = fixture.mailbox.with_cell_mut(|_| drained.borrow_mut().extend(close(&fixture.mailbox)));
  assert!(borrowed.is_some(), "the actor is in its slot");
  assert!(drained.borrow().is_empty(), "the borrower has the buffer");
  assert_eq!(fixture.seen(), (Vec::from([1]), Vec::from([2, 3])));
  assert!(matches!(fixture.mailbox.acquire_cell_for_run(), AcquireCell::Closed));
}
