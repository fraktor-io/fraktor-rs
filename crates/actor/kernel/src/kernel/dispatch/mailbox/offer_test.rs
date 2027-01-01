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

//! Which messages a sender pushes without a failure catcher around it, and that
//! a run handles each of them.

use alloc::boxed::Box;
use core::cell::Cell;
use std::sync::{Arc as StdArc, Mutex};
use std::vec::Vec;

use fraktor_actor_domain::actor::Address;

use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
  },
  dispatch::{
    mailbox::{Mailbox, MailboxCell, Next, RunOutcome},
    message_queue::{MessageQueue, UnboundedQueue, UnstartedQueue},
    MessageDispatcherInterceptor, RunLimits, SystemMessage, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory, Weak},
};

/// Notes the numbers it is handed.
struct Recorder(StdArc<Mutex<Vec<u32>>>);

impl MailboxCell for Recorder {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.0.lock().unwrap().push(number(&envelope));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// An interceptor that does nothing, whose reports are the user's code all the
/// same.
struct Silent;

impl MessageDispatcherInterceptor for Silent {}

fn receiver() -> ActorRef {
  let root = RootActorPath::new(Address::new("fraktor", "offer-test"));
  next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()))
}

fn envelope(number: u32) -> Envelope {
  Envelope::without_recipient(Message::new(number), receiver().no_sender())
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a number")
}

/// A mailbox on `queue`, and what its actor has handled.
fn mailbox_on(queue: Arc<dyn MessageQueue>) -> (Mailbox<Recorder>, StdArc<Mutex<Vec<u32>>>) {
  let handled = StdArc::default();
  let limits = RunLimits::new(Throughput::new(5));
  let mailbox = Mailbox::for_actor(queue, limits, Weak::new(), Arc::new(|_refused: Envelope, _| {}));
  mailbox.install_cell(Recorder(StdArc::clone(&handled)));
  (mailbox, handled)
}

/// A mailbox with a plain queue of its own.
fn plain() -> (Mailbox<Recorder>, StdArc<Mutex<Vec<u32>>>) {
  let (mailbox, handled) = mailbox_on(Arc::new(UnboundedQueue::new(&SpinLockFactory)));
  (mailbox.with_plain_queue(true), handled)
}

/// What a plain push of `number` returns: whether a run may be needed, or the
/// number that came back.
fn push(mailbox: &Mailbox<Recorder>, number_sent: u32) -> Result<bool, u32> {
  mailbox.push_plainly(envelope(number_sent)).map_err(|refused| number(&refused))
}

#[test]
fn the_push_that_finds_the_actor_idle_makes_the_run_for_those_that_follow() {
  let (mailbox, handled) = plain();
  let mailbox = Arc::new(mailbox);

  assert_eq!(push(&mailbox, 1), Ok(true), "nobody runs the mailbox yet");
  let run = Mailbox::try_schedule_after_fence(&mailbox).expect("this push makes the run");
  assert_eq!([push(&mailbox, 2), push(&mailbox, 3)], [Ok(false); 2], "the run that waits takes both");

  assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
  assert_eq!(*handled.lock().unwrap(), [1, 2, 3]);
  assert_eq!(push(&mailbox, 4), Ok(true), "the actor is idle again");
}

/// A push takes no lock, so only a send can leave its run to a start that may begin to hand on
/// meanwhile (`RepointableActorRef.scala:267-281`, #3969).
#[test]
fn a_push_before_the_start_comes_back_and_the_send_leaves_the_run_to_the_start() {
  let (mailbox, _) = plain();
  let mailbox = Arc::new(mailbox.with_deferred_start(true));

  assert_eq!(push(&mailbox, 1), Err(1), "the actor has not started");
  assert!(matches!(Mailbox::send(&mailbox, envelope(1)), Ok(None)), "the mailbox is open");
  assert!(Mailbox::try_schedule_after_fence(&mailbox).is_none(), "nobody can make the run before the start");
  assert_eq!(mailbox.close().messages.iter().map(number).collect::<Vec<_>>(), [1], "the message waits on the queue");
}

/// The mailbox type of a pool gets the reference of the head before the pool makes its
/// routees, and both hold the start. A stop from there is in the one `UnstartedCell` that
/// `replaceWith` empties (`RepointableActorRef.scala:95-104`, `:224-240`).
#[test]
fn a_start_held_twice_hands_on_the_system_messages_from_before() {
  let (mailbox, _) = plain();
  let mailbox = Arc::new(mailbox);
  mailbox.hold_start();
  for message in [SystemMessage::Suspend, SystemMessage::Terminate] {
    assert!(matches!(Mailbox::system_send(&mailbox, message), Ok(None)), "the mailbox is open");
  }
  mailbox.hold_start();
  let handed_on = Cell::new(0);

  assert!(Mailbox::start(&mailbox, || {}, |_| handed_on.set(handed_on.get() + 1)));

  assert_eq!(handed_on.get(), 2, "each of them has a run of its own");
}

/// The catcher stands for the `catch` around a send of Pekko
/// (`actor/dungeon/Dispatch.scala:172-179`), so the push of everything that
/// may run code of the user's, or that waits for another step, goes through it.
#[test]
fn a_push_that_may_run_code_of_the_users_comes_back() {
  let (unmarked, _) = mailbox_on(Arc::new(UnboundedQueue::new(&SpinLockFactory)));
  assert_eq!(push(&unmarked, 1), Err(1), "a queue of another kind");

  let (observed, _) = plain();
  let interceptor: Arc<dyn MessageDispatcherInterceptor> = Arc::new(Silent);
  observed.observer.attach(Some(Arc::downgrade(&interceptor)), &receiver());
  assert_eq!(push(&observed, 1), Err(1), "an interceptor looks on");

  let (head, _) = plain();
  head.mark_routing_head();
  assert_eq!(push(&head, 1), Err(1), "the head of a router that starts");

  assert!([&unmarked, &observed, &head].into_iter().all(|mailbox| !mailbox.has_messages()), "nothing is queued");
}

#[test]
fn an_attached_actor_takes_a_plain_push_once_its_own_queue_has_taken_over() {
  let build = || Arc::new(UnboundedQueue::new(&SpinLockFactory)) as Arc<dyn MessageQueue>;
  let unstarted = Arc::new(UnstartedQueue::new(Box::new(build), &SpinLockFactory));
  let (mailbox, _) = mailbox_on(Arc::new(Arc::clone(&unstarted)));
  let mailbox = Arc::new(mailbox.with_plain_queue(true).with_unstarted_queue(unstarted));

  assert_eq!(push(&mailbox, 1), Err(1), "nobody has built the queue yet");
  let nothing_kept = |_| panic!("nothing was kept");
  let moved = mailbox.build_unstarted_queue(&ActorRef::ignore(), nothing_kept, |_| {});
  assert!(moved.creation_failure.is_none(), "the queue is built");

  assert_eq!(push(&mailbox, 2), Ok(true));
  assert_eq!(mailbox.close().messages.iter().map(number).collect::<Vec<_>>(), [2]);
}

#[test]
fn a_closed_mailbox_hands_a_plain_push_back() {
  let (mailbox, _) = plain();
  assert_eq!(push(&mailbox, 1), Ok(true));
  let queued: Vec<_> = mailbox.close().messages.iter().map(number).collect();

  assert_eq!(queued, [1], "the close takes what was queued");
  assert_eq!(push(&mailbox, 2), Err(2), "the sender takes it to the dead letters");
}
