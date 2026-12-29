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

//! What a send to a classic actor and its delivery cost.

use std::sync::mpsc;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;

use super::harness::{
  allocated_bytes, catches, counted, follow_message, handles, references, report, sink, steady, Counts, Path, Rig,
  POOL_SECTIONS_OF_A_HAND_OVER, THROUGHPUT,
};

/// A send and its delivery in every state of the mailbox.
///
/// **One or two allocations?** #101 has tables with either number. A send makes
/// two: the message (`Message::new`) and the node of the queue
/// (`AtomicList::push`). It was one while the queue had a lock and kept the
/// envelopes in a buffer. #2319 took the lock away and put each envelope in a
/// node. The rows with one allocation after #2319 were counted together with
/// #2387, which kept the envelope inside the message and was closed without a
/// merge. The amortized 0.2 beside them was the boxed ticket of a run, which is
/// gone (#2480).
#[test]
fn a_send_makes_two_allocations_and_takes_no_lock() {
  let path = Path::of("child", |rig| {
    let child = rig.child();
    move || child.tell(1_u32, child.no_sender())
  });

  assert_eq!(path.scheduled_send, Counts { allocations: 2, sections: 0, submitted: 0 });
  assert_eq!(path.idle_send, Counts { allocations: 2, sections: POOL_SECTIONS_OF_A_HAND_OVER, submitted: 1 });
  // The run has the one consumer of the mailbox's own queue, so no dequeue and no look
  // takes a lock (#2416).
  assert_eq!(path.run_of_one, Counts::default());
  assert_eq!(path.delivery(), Counts::default());
  assert_eq!(path.full_run, Counts::default());
  assert_eq!(path.full_run_with_rest, Counts { allocations: 0, sections: POOL_SECTIONS_OF_A_HAND_OVER, submitted: 1 });
}

/// `system.actor_of` keeps what comes before the start in a queue of its own
/// (`UnstartedQueue`). Nothing is kept there once the real queue has taken over.
/// Pekko sends to the real cell alone after `swapCell`
/// (`RepointableActorRef.scala:195`, `:247-249`). The queue changes at the start, so
/// it stays behind `MessageQueue`, and its consumer keeps the lock that a child does
/// not have (#2416). A send costs what it costs to a child.
#[test]
fn a_run_of_a_top_level_actor_takes_only_the_lock_of_its_consumer() {
  let path = Path::of("top_level", |rig| {
    let actor = rig.system.actor_of(sink());
    move || actor.tell(1_u32, actor.no_sender())
  });

  assert_eq!(path.scheduled_send, Counts { allocations: 2, sections: 0, submitted: 0 });
  assert_eq!(path.idle_send, Counts { allocations: 2, sections: POOL_SECTIONS_OF_A_HAND_OVER, submitted: 1 });
  // One section takes the envelope, one finds the queue empty, and one looks
  // again once the actor is idle.
  assert_eq!(path.run_of_one, Counts { allocations: 0, sections: 3, submitted: 0 });
  assert_eq!(path.delivery(), Counts { allocations: 0, sections: 1, submitted: 0 });
  // The throughput ends the run before it finds the queue empty.
  assert_eq!(path.full_run, Counts { allocations: 0, sections: 6, submitted: 0 });
  assert_eq!(
    path.full_run_with_rest,
    Counts { allocations: 0, sections: 6 + POOL_SECTIONS_OF_A_HAND_OVER, submitted: 1 }
  );
}

#[test]
fn a_message_that_is_made_before_the_send_leaves_the_send_one_allocation() {
  let node = counted("ready_message", |rig| {
    let child = rig.child();
    steady(|| {
      let message = Message::new(1_u32);
      let mut bytes = 0;
      let counts = rig.count(|_| bytes = allocated_bytes(|| child.tell(message, child.no_sender())));
      assert_eq!(bytes, 5 * size_of::<usize>(), "the next node, the message, its sender, and two for a recipient");
      rig.run_all();
      counts
    })
  });
  assert_eq!(node.allocations, 1, "the node of the queue");
}

/// The failure catcher stands for the `catch` around every send of Pekko
/// (`actor/dungeon/Dispatch.scala:172-179`). A send needs it for what the user
/// may have written, such as the executor that gets the run. The push on the
/// default queue is not among that.
#[test]
fn only_a_send_that_hands_a_run_over_needs_the_failure_catcher() {
  counted("catcher", |rig| {
    let receivers = [("child", rig.child()), ("top_level", rig.system.actor_of(sink()))];
    rig.run_all();
    for (name, receiver) in receivers {
      let [idle, scheduled, again] = [(); 3].map(|()| catches(|| receiver.tell(1_u32, receiver.no_sender())));
      report(&format!("{name}: catcher runs of an idle send"), &idle);
      report(&format!("{name}: catcher runs of a scheduled send"), &scheduled);
      assert_eq!([idle, scheduled, again], [1, 0, 0]);
      rig.run_all();
    }
    Counts::default()
  });
}

/// Returns how many handles of `sender` the messages take that `tell` sends, each
/// while it waits. A handle is one atomic increment, and one decrement later.
pub(crate) fn sender_handles(rig: &Rig, sender: &ActorRef, tell: impl Fn()) -> usize {
  let before = references(sender);
  (0..THROUGHPUT).for_each(|_| tell());
  let taken = references(sender) - before;
  rig.run_all();
  assert_eq!(references(sender), before, "a handled message gives its handle back");
  assert_eq!(taken % THROUGHPUT, 0, "every message takes the same");
  taken / THROUGHPUT
}

/// All the threads that send share the dead letters, so a count that every
/// message without a sender changes moves between their cores (#101).
#[test]
fn only_a_message_with_a_sender_takes_a_handle_and_it_takes_one() {
  counted("senders", |rig| {
    let (child, sender) = (rig.child(), rig.child());
    let dead_letters = rig.system.dead_letters();
    let nobody = sender_handles(rig, &dead_letters, || child.tell(1_u32, child.no_sender()));
    let named = sender_handles(rig, &sender, || child.tell(1_u32, sender.clone()));
    assert_eq!((nobody, named), (0, 1));
    Counts::default()
  });
}

#[test]
fn the_handles_of_a_reference_are_counted() {
  counted("references", |rig| {
    let child = rig.child();
    let before = references(&child);
    let clone = child.clone();
    assert_eq!(references(&child), before + 1);
    drop(clone);
    assert_eq!(references(&child), before);
    Counts::default()
  });
}

#[test]
fn the_handles_of_a_message_are_counted() {
  let message = follow_message(|| Message::new(1_u32));
  assert_eq!(handles(), 1);
  let clone = message.clone();
  assert_eq!(handles(), 2);
  drop(message);
  assert_eq!(handles(), 1);
  drop(clone);
  assert_eq!(handles(), 0, "the memory of the message is free again");
}

/// Tells how many handles its message has while it handles it.
struct Witness {
  retains: bool,
  seen: mpsc::Sender<usize>,
}

impl Actor for Witness {
  fn retains_message_during_receive(&self) -> bool {
    self.retains
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.seen.send(handles()).map_err(|_| ActorError::message("the test has ended"))
  }
}

fn handles_in_receive(retains: bool) -> usize {
  let (seen, receiver) = mpsc::channel();
  counted("handles", |rig| {
    let seen = seen.clone();
    let props = Props::new(move || Witness { retains, seen: seen.clone() });
    let witness = rig.inside(|context| context.actor_of_anonymous(props));
    let counts = rig.count(|_| follow_message(|| witness.tell(1_u32, witness.no_sender())));
    assert_eq!(handles(), 1, "the queue has the only handle");
    rig.run_all();
    assert_eq!(handles(), 0, "nobody keeps a handled message");
    counts
  });
  let answers: Vec<_> = receiver.try_iter().collect();
  assert_eq!(answers[0], answers[1], "a counting lock changes no handle");
  answers[0]
}

/// The current message of the context is the one clone. `stash` puts it aside,
/// and a failure leaves it for `pre_restart` (`ActorCell::receive`).
#[test]
fn a_delivery_clones_a_message_once_unless_the_actor_keeps_none() {
  let (retained, taken) = (handles_in_receive(true), handles_in_receive(false));
  report("classic: clones of a message in its delivery", &(retained - 1));
  report("classic: clones of a message in its delivery, if the actor keeps none", &(taken - 1));
  assert_eq!((retained, taken), (2, 1));
}
