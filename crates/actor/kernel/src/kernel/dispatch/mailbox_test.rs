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

//! P3 of the design of #234 (section 7.3) and the gate of a mailbox: what is
//! sent after closing is turned away, and every message sent is handled, still
//! queued, or a dead letter. A queue shared by a team stays when one member
//! closes.

use crate::kernel::actor::actor_ref::ActorRef;
use alloc::{boxed::Box, format};
use core::ops::ControlFlow;
use std::vec::Vec;

use super::{own_queue::Seat, Mailbox, MailboxQueue};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::balancing_dispatcher::BalancingTeam;
use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::Next;
use crate::kernel::dispatch::mailbox::RefusedRoute;
use crate::kernel::dispatch::mailbox::RunOutcome;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::RunLimits;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::dispatch::Throughput;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::atomic_list::ListNode;
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::tests::Moved;
use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::PanicPayload;

// The wait of a sender on a full bounded queue, and the replay of
// specs/bounded_push_wait.qnt (#1223).
mod bounded_push_wait_mbt_test;

// A normal send without the gate to a queue that closes on its drain, and the
// replay of specs/mailbox_closing_queue.qnt (#95).
mod mailbox_closing_queue_mbt_test;

// A normal send without the gate to any other queue and the close that waits
// for it, and the replay of specs/mailbox_send_admission.qnt (#2325).
mod mailbox_send_admission_mbt_test;

// The threads that these replays stop inside a call of the queue, and the queue
// that calls its own mailbox back from there (#2528).
mod queue_stops_test;

// A queue that sends a system message to its own actor (#2439).
mod system_send_from_queue_test;

// The move of what an attached actor's mailbox kept to the queue its guardian
// built, and the replay of specs/unstarted_queue.qnt (#95).
mod unstarted_queue_mbt_test;

// The takeover of that queue, after which a look asks nobody else, and the replay
// of specs/impl/unstarted_queue_takeover_impl.qnt (#2945).
mod unstarted_queue_takeover_mbt_test;

// A cell that keeps the numbers of the messages it handled.
use crate::kernel::dispatch::message_queue::BoundedQueue;
use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessagePriority;
use crate::kernel::dispatch::message_queue::PriorityQueue;
use crate::kernel::dispatch::message_queue::UnstartedQueue;
use crate::kernel::sync::Weak;
use core::mem;
use core::result;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::sync::RawLock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use std::boxed;
use std::env;
use std::io;
use std::panic as std_panic;
use std::sync::atomic;
use std::sync::mpsc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::TryLockError;
use std::thread;
use std::time::Duration;
use std::vec;
#[derive(Default)]
struct Keeper {
  handled: Vec<u32>,
}

impl MailboxCell for Keeper {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    self.handled.push(number(&envelope));
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "mailbox-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

fn unbounded() -> Arc<dyn MessageQueue> {
  Arc::new(UnboundedQueue::new(&SpinLockFactory))
}

fn mailbox(queue: Arc<dyn MessageQueue>, shared: bool) -> Mailbox<Keeper> {
  if shared {
    let team = Arc::new(BalancingTeam::new(queue, true, &SpinLockFactory));
    Mailbox::of_team(Keeper::default(), team, RunLimits::new(Throughput::new(5)))
  } else {
    Mailbox::new(Keeper::default(), queue, RunLimits::new(Throughput::new(5)))
  }
}

#[derive(Clone, Copy, Debug)]
enum Op {
  // A sender enqueues a normal message to member 0 or 1.
  Send(usize),
  // A sender enqueues a system message to member 0 or 1.
  SystemSend(usize),
  // The queue hands out one message (whoever runs it).
  Take,
  // Member 0 or 1 takes one system message.
  SystemTake(usize),
  // Member 0 or 1 closes.
  Close(usize),
}

const ALPHABET: [Op; 9] = [
  Op::Send(0),
  Op::Send(1),
  Op::SystemSend(0),
  Op::SystemSend(1),
  Op::Take,
  Op::SystemTake(0),
  Op::SystemTake(1),
  Op::Close(0),
  Op::Close(1),
];

#[derive(Default)]
struct Tally {
  sent: usize,
  handled: usize,
  dead: usize,
  system_sent: [usize; 2],
  system_handled: [usize; 2],
  system_dead: [usize; 2],
}

// Runs `ops` on two mailboxes. With `shared`, both share one queue, as a
// balancing team does; without, each has its own.
fn check(ops: &[Op], shared: bool) {
  let shared_queue = unbounded();
  let members: [Mailbox<Keeper>; 2] = if shared {
    [mailbox(Arc::clone(&shared_queue), true), mailbox(Arc::clone(&shared_queue), true)]
  } else {
    [mailbox(unbounded(), false), mailbox(unbounded(), false)]
  };
  let mut tally = Tally::default();
  let mut next = 0;
  for (index, op) in ops.iter().enumerate() {
    let context = format!("shared={shared}: {:?}", &ops[..=index]);
    match *op {
      | Op::Send(to) => {
        tally.sent += 1;
        next += 1;
        let was_closed = members[to].is_closed();
        match members[to].enqueue(envelope(next)) {
          | Ok(()) => assert!(shared || !was_closed, "a closed mailbox took a message: {context}"),
          | Err(rejected) => {
            assert!(!shared && was_closed, "only a closed mailbox turns a message away: {context}");
            assert_eq!(number(&rejected.into_one()), next, "{context}");
            tally.dead += 1;
          },
        }
      },
      | Op::SystemSend(to) => {
        tally.system_sent[to] += 1;
        let was_closed = members[to].is_closed();
        match members[to].system_enqueue(SystemMessage::Resume { cause: None }) {
          | Ok(()) => assert!(!was_closed, "a closed mailbox took a system message: {context}"),
          | Err(_) => {
            assert!(was_closed, "{context}");
            tally.system_dead[to] += 1;
          },
        }
      },
      | Op::Take => {
        // In a team the shared queue is one; each member's own queue otherwise.
        let taken = members.iter().find_map(|member| member.queue.dequeue(None));
        if taken.is_some() {
          tally.handled += 1;
        }
      },
      | Op::SystemTake(member) => {
        // A run drains the waiting batch of system messages.
        let batch = members[member].system.take().reversed();
        tally.system_handled[member] += batch.count();
      },
      | Op::Close(member) => {
        let was_closed = members[member].is_closed();
        let drain = members[member].close();
        if was_closed || shared {
          assert!(drain.messages.is_empty(), "closing gives no normal messages: {context}");
        }
        if was_closed {
          assert!(drain.system.is_empty(), "closing twice gives nothing: {context}");
        }
        tally.dead += drain.messages.len();
        tally.system_dead[member] += drain.system.len();
        assert!(members[member].is_closed(), "{context}");
      },
    }
    let queued: usize =
      if shared { shared_queue.number_of_messages() } else { members.iter().map(Mailbox::number_of_messages).sum() };
    assert_eq!(tally.sent, tally.handled + queued + tally.dead, "every message is handled, queued or dead: {context}");
    if shared {
      assert_eq!(tally.dead, 0, "a team's queue never sends messages to dead letters: {context}");
    }
    for member in 0..2 {
      let system_queued = members[member].queued_system_messages().len();
      assert_eq!(
        tally.system_sent[member],
        tally.system_handled[member] + system_queued + tally.system_dead[member],
        "every system message is handled, queued or dead: {context}"
      );
      if members[member].is_closed() {
        assert_eq!(system_queued, 0, "a closed mailbox holds no system message: {context}");
        if !shared {
          assert_eq!(members[member].number_of_messages(), 0, "a closed mailbox holds no message: {context}");
        }
      }
    }
  }
}

fn sequences(max: usize, mut visit: impl FnMut(&[Op])) {
  let mut frontier: Vec<Vec<Op>> = vec![Vec::new()];
  visit(&[]);
  for _ in 0..max {
    let mut next = Vec::with_capacity(frontier.len() * ALPHABET.len());
    for sequence in &frontier {
      for op in ALPHABET {
        let mut longer = sequence.clone();
        longer.push(op);
        visit(&longer);
        next.push(longer);
      }
    }
    frontier = next;
  }
}

// Every sequence of up to 5 operations over two members.
#[test]
fn mailboxes_with_their_own_queues_turn_away_what_comes_after_closing() {
  sequences(5, |ops| check(ops, false));
}

#[test]
fn a_team_keeps_its_shared_queue_when_a_member_closes() {
  sequences(5, |ops| check(ops, true));
}

// Senders put messages on a mailbox without its gate while another thread
// closes it (#2325): each message is either turned away by the send, or taken
// by the close's drain, never both and never neither, and nothing reaches the
// queue after the drain.
#[test]
fn a_close_racing_senders_without_the_gate_loses_no_message() {
  const SENDERS: u32 = 4;
  const PER_SENDER: u32 = 2_000;
  for _ in 0..20 {
    let mailbox = Arc::new(mailbox(unbounded(), false));
    let start = Arc::new(Barrier::new(SENDERS as usize + 1));
    let senders: Vec<_> = (0..SENDERS)
      .map(|sender| {
        let mailbox = Arc::clone(&mailbox);
        let start = Arc::clone(&start);
        thread::spawn(move || {
          start.wait();
          let mut refused = Vec::new();
          for value in 0..PER_SENDER {
            if let Err(back) = mailbox.enqueue(envelope(sender * PER_SENDER + value)) {
              refused.extend(back.into_vec().iter().map(number));
            }
          }
          refused
        })
      })
      .collect();
    start.wait();
    let drain = mailbox.close();
    let mut seen: Vec<u32> = drain.messages.iter().map(number).collect();
    for sender in senders {
      seen.extend(sender.join().expect("a sender"));
    }
    assert_eq!(mailbox.number_of_messages(), 0, "a message reached the queue after the drain");
    seen.sort_unstable();
    assert_eq!(seen, (0..SENDERS * PER_SENDER).collect::<Vec<_>>(), "every message is drained or refused once");
  }
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

// A queue whose `enqueue_classified` holds its sender on its way to the queue
// until the test lets it go.
struct HeldQueue {
  inner: UnboundedQueue,
  closes_on_drain: bool,
  entered: Mutex<mpsc::Sender<()>>,
  release: Mutex<mpsc::Receiver<()>>,
}

impl MessageQueue for HeldQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.entered.lock().unwrap().send(()).expect("the test waits for the sender");
    self.release.lock().unwrap().recv().expect("the test lets the sender go");
    self.inner.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.closes_on_drain
  }

  // A drained queue has room, so a sender that asked would offer again for good.
  fn wait_for_room(&self, _spent: &mut Duration) -> bool {
    panic!("a sender waits for room in a closed mailbox")
  }
}

// `Mailbox::close` does not wait for a sender inside a non-closing custom
// queue (#2439): it drains what is already queued and returns immediately.
// When the held sender finishes pushing after the drain, its post-enqueue
// check drains the late envelope back for dead letters so nothing is lost.
#[test]
fn close_passes_a_held_sender_on_a_non_closing_queue_and_routes_its_envelope() {
  let (entered_tx, entered) = mpsc::channel();
  let (release, release_rx) = mpsc::channel();
  let queue = Arc::new(HeldQueue {
    inner: UnboundedQueue::new(&SpinLockFactory),
    closes_on_drain: false,
    entered: Mutex::new(entered_tx),
    release: Mutex::new(release_rx),
  });
  let mailbox = Arc::new(mailbox(queue, false));
  release.send(()).expect("the queue lets the first sender pass");
  assert!(mailbox.enqueue(envelope(1)).is_ok());
  let held = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || {
      mailbox.enqueue(envelope(2)).map_err(|refused| refused.into_vec().iter().map(number).collect::<Vec<_>>())
    })
  };
  for _ in 0..2 {
    entered.recv_timeout(dilated(Duration::from_secs(5))).expect("a sender reaches the queue");
  }

  let (closed_tx, closed) = mpsc::channel();
  let closer = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || closed_tx.send(mailbox.close().messages.iter().map(number).collect::<Vec<_>>()).ok())
  };
  let drained = closed.recv_timeout(dilated(Duration::from_secs(5))).expect("close must not wait for the held sender");
  closer.join().expect("the closer");
  assert_eq!(drained, [1], "close drains everything queued before it");

  let late: Vec<_> = (0..4_u32)
    .map(|sender| {
      let mailbox = Arc::clone(&mailbox);
      thread::spawn(move || (0..1_000).all(|value| mailbox.enqueue(envelope(100 + sender * 1_000 + value)).is_err()))
    })
    .collect();
  for sender in late {
    assert!(sender.join().expect("a late sender"), "a sender after the close is turned away");
  }

  release.send(()).expect("the held sender waits");
  assert_eq!(held.join().expect("the held sender"), Err(vec![2]), "the held sender drains its own late envelope");
  assert_eq!(mailbox.number_of_messages(), 0, "no envelope remains in the closed queue");
}

// Many senders racing a close on a non-closing queue lose no message and
// duplicate none (#2439).
#[test]
fn a_close_racing_senders_on_a_non_closing_queue_loses_no_message() {
  const SENDERS: u32 = 4;
  const PER_SENDER: u32 = 2_000;
  for _ in 0..20 {
    let queue: Arc<dyn MessageQueue> = Arc::new(BoundedQueue::new((SENDERS * PER_SENDER) as usize, &SpinLockFactory));
    let mailbox = Arc::new(mailbox(queue, false));
    let start = Arc::new(Barrier::new(SENDERS as usize + 1));
    let senders: Vec<_> = (0..SENDERS)
      .map(|sender| {
        let mailbox = Arc::clone(&mailbox);
        let start = Arc::clone(&start);
        thread::spawn(move || {
          start.wait();
          let mut refused = Vec::new();
          for value in 0..PER_SENDER {
            if let Err(back) = mailbox.enqueue(envelope(sender * PER_SENDER + value)) {
              refused.extend(back.into_vec().iter().map(number));
            }
          }
          refused
        })
      })
      .collect();
    start.wait();
    let drain = mailbox.close();
    let mut seen: Vec<u32> = drain.messages.iter().map(number).collect();
    for sender in senders {
      seen.extend(sender.join().expect("a sender"));
    }
    assert_eq!(mailbox.number_of_messages(), 0, "a message reached the queue after the close");
    seen.sort_unstable();
    assert_eq!(seen, (0..SENDERS * PER_SENDER).collect::<Vec<_>>(), "every message is drained or refused once");
  }
}

// A sender that stops on its way to a queue that closes on its drain does not
// hold the close up. Once it goes on, it gets its envelope back and does not
// wait for room (#95).
#[test]
fn close_passes_a_sender_on_its_way_to_a_queue_that_closes_on_its_drain() {
  let (entered_tx, entered) = mpsc::channel();
  let (release, release_rx) = mpsc::channel();
  let queue = Arc::new(HeldQueue {
    inner: UnboundedQueue::new(&SpinLockFactory),
    closes_on_drain: true,
    entered: Mutex::new(entered_tx),
    release: Mutex::new(release_rx),
  });
  let mailbox = Arc::new(mailbox(queue, false));
  release.send(()).expect("the queue lets the first sender pass");
  assert!(mailbox.enqueue(envelope(1)).is_ok());
  let held = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || mailbox.enqueue(envelope(2)).map_err(|refused| number(&refused.into_one())))
  };
  for _ in 0..2 {
    entered.recv_timeout(dilated(Duration::from_secs(5))).expect("a sender reaches the queue");
  }

  let (closed_tx, closed) = mpsc::channel();
  let closer = {
    let mailbox = Arc::clone(&mailbox);
    thread::spawn(move || closed_tx.send(mailbox.close().messages.iter().map(number).collect::<Vec<_>>()).ok())
  };
  let drained = closed.recv_timeout(dilated(Duration::from_secs(5))).expect("the close waits for no sender");
  closer.join().expect("the closer");
  assert_eq!(drained, [1]);

  release.send(()).expect("the held sender waits");
  assert_eq!(held.join().expect("the held sender"), Err(2), "the sender gets its envelope back");
  assert_eq!(mailbox.number_of_messages(), 0, "an envelope reached the queue after its drain");
}

// A close passes a sender (or an actor putting stashed messages first) inside
// a custom queue without waiting, both the queue's drain and the sender's
// callback get an answer from the mailbox, and the late envelope is drained
// for dead letters (#2439, #2528).
#[test]
fn a_queue_may_call_its_mailbox_while_a_close_passes_it() {
  use queue_stops_test::{Answer, At, CallingQueue, Stopping};

  for puts_first in [false, true] {
    let queue = Arc::new(CallingQueue::new(Arc::new(BoundedQueue::new(2, &SpinLockFactory))));
    let mailbox = Arc::new(mailbox(Arc::clone(&queue) as _, false));
    queue.way_back.lead_to(&mailbox);
    let sending = {
      let mailbox = Arc::clone(&mailbox);
      Stopping::start(&[At::Put], move || {
        if puts_first {
          mailbox.enqueue_first(vec![envelope(1)]).err().unwrap_or_default()
        } else {
          mailbox.enqueue(envelope(1)).err().map(|refused| refused.into_vec()).unwrap_or_default()
        }
      })
    };
    assert_eq!(sending.next_stop().expect("the sender stops"), Some(At::Put));
    let closing = {
      let mailbox = Arc::clone(&mailbox);
      Stopping::start(&[At::Drain], move || mailbox.close().messages)
    };
    // The close reaches `drain` immediately without waiting for the sender.
    let drained = closing.ends_from(At::Drain).expect("the close drains without waiting for the sender");
    assert!(drained.is_empty(), "the held sender has not pushed yet");
    assert_eq!(queue.way_back.answer(), Answer::TurnedAway);

    assert_eq!(sending.goes_on().expect("the mailbox answers the queue of the sender"), None);
    assert_eq!(queue.way_back.answer(), Answer::TurnedAway);
    let late = sending.ends().expect("the sender drains its own late envelope");
    assert_eq!(late.iter().map(number).collect::<Vec<_>>(), [1]);
    assert_eq!(mailbox.number_of_messages(), 0);
  }
}

// A mailbox may close before its guardian builds its queue. Nobody drains that
// queue afterwards, so it must take nothing (#95).
#[test]
fn a_queue_built_after_the_close_hands_every_envelope_back() {
  let unstarted = Arc::new(UnstartedQueue::new(Box::new(unbounded), &SpinLockFactory));
  let queue = Arc::from(Box::new(Arc::clone(&unstarted)) as Box<dyn MessageQueue>);
  let mailbox = Arc::new(mailbox(queue, false).with_unstarted_queue(unstarted));
  assert!(mailbox.enqueue(envelope(1)).is_ok());
  assert_eq!(mailbox.close().messages.iter().map(number).collect::<Vec<_>>(), [1]);

  assert!(mailbox
    .build_unstarted_queue(&ActorRef::ignore(), |_| panic!("the close took what was kept"), |_| {})
    .creation_failure
    .is_none());
  let refused = mailbox.enqueue(envelope(2)).map_err(|refused| number(&refused.into_one()));
  assert_eq!(refused, Err(2), "the sender gets its envelope back");
  assert_eq!(mailbox.number_of_messages(), 0, "an envelope reached the queue of a closed mailbox");
}

#[test]
fn closing_one_member_leaves_the_shared_queue_to_the_other() {
  let queue = unbounded();
  let first = Arc::new(mailbox(Arc::clone(&queue), true));
  let second = Arc::new(mailbox(Arc::clone(&queue), true));
  for value in 1..=3 {
    assert!(first.enqueue(envelope(value)).is_ok(), "a team's queue takes the message");
  }

  let drain = first.close();
  assert!(drain.messages.is_empty() && drain.system.is_empty());
  assert!(first.enqueue(envelope(4)).is_ok(), "a message for a closed member still goes to the team's queue");
  assert_eq!(queue.number_of_messages(), 4);
  assert!(Mailbox::try_schedule(&first).is_none(), "a closed member is never scheduled");

  let run = Mailbox::try_schedule(&second).expect("the other member has work");
  assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
  assert_eq!(second.take_cell().handled, [1, 2, 3, 4]);
  assert_eq!(queue.number_of_messages(), 0);
}

#[test]
fn closing_a_mailbox_with_its_own_queue_hands_back_what_it_held() {
  let mailbox = mailbox(unbounded(), false);
  assert!(mailbox.enqueue(envelope(1)).is_ok(), "open");
  assert!(mailbox.enqueue(envelope(2)).is_ok(), "open");
  mailbox.system_enqueue(SystemMessage::Resume { cause: None }).expect("open");
  mailbox.system_enqueue(SystemMessage::Create { failure: None }).expect("open");

  let drain = mailbox.close();

  assert_eq!(drain.messages.iter().map(number).collect::<Vec<_>>(), [1, 2]);
  assert!(matches!(drain.system.as_slice(), [SystemMessage::Resume { cause: None }, SystemMessage::Create { .. }]));
  assert_eq!(number(&mailbox.enqueue(envelope(3)).expect_err("closed").into_one()), 3);
  assert!(matches!(mailbox.system_enqueue(SystemMessage::Create { failure: None }), Err(SystemMessage::Create { .. })));
  assert!(!mailbox.has_messages() && !mailbox.has_system_messages());
}

#[test]
fn issue533_open_unwind_in_a_large_burst_leaves_its_last_message_to_the_next_run() {
  const BURST_SIZE: usize = 8_192;

  #[derive(Debug)]
  struct PenultimatePanic;

  struct BurstCell;

  impl MailboxCell for BurstCell {
    type Env<'a> = (usize, usize);

    fn invoke(&mut self, _seen: &mut Self::Env<'_>, _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
      panic!("only system messages were sent");
    }

    fn system_invoke(&mut self, (attempts, last): &mut Self::Env<'_>, mailbox: &Mailbox<Self>, message: SystemMessage) {
      *attempts += 1;
      match message {
        | SystemMessage::Suspend => assert!(*attempts < BURST_SIZE - 1),
        | SystemMessage::Create { .. } => {
          assert_eq!(*attempts, BURST_SIZE - 1);
          // A newer arrival queued during the drain stays on the list after
          // the unwinding run drops the remaining taken batch (`Mailbox.scala:305-318`).
          mailbox.system_enqueue(SystemMessage::Resume { cause: None }).expect("open");
          std_panic::panic_any(PenultimatePanic);
        },
        | SystemMessage::Resume { cause: None } => *last += 1,
        | other => panic!("unexpected system message: {other:?}"),
      }
    }
  }

  let executor = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
  let mailbox = Arc::new(Mailbox::for_actor(
    unbounded(),
    RunLimits::new(Throughput::new(5)),
    Arc::downgrade(&executor),
    Mailbox::<BurstCell>::recording_refused_route(),
  ));
  mailbox.install_cell(BurstCell);
  for _ in 0..BURST_SIZE - 2 {
    mailbox.system_enqueue(SystemMessage::Suspend).expect("open");
  }
  mailbox.system_enqueue(SystemMessage::Create { failure: None }).expect("open");
  // Trailing messages in the same taken batch are dropped iteratively on unwind
  // without stack overflow, while newer arrivals remain queued.
  for _ in 0..BURST_SIZE {
    mailbox.system_enqueue(SystemMessage::Suspend).expect("open");
  }
  Mailbox::schedule(&mailbox);

  let mut seen = (0, 0);
  let run = ManualExecutor::pop_run(&executor).expect("the burst should be scheduled");
  let Err(error) = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| run.run(&mut seen, None))) else {
    panic!("the penultimate message should unwind");
  };
  assert!(error.is::<PenultimatePanic>());
  assert_eq!(seen, (BURST_SIZE - 1, 0));
  assert!(!mailbox.is_closed());
  assert!(mailbox.has_cell());
  assert!(matches!(mailbox.queued_system_messages().as_slice(), [SystemMessage::Resume { cause: None }]));

  let run = ManualExecutor::pop_run(&executor).expect("the newer arrival should be rescheduled");
  assert!(executor.is_empty(), "only one run should be rescheduled");
  assert!(matches!(run.run(&mut seen, None).outcome, RunOutcome::Idle));
  assert_eq!(seen, (BURST_SIZE, 1));
  assert!(!mailbox.has_system_messages());
  assert!(executor.is_empty());
  assert!(Mailbox::try_schedule(&mailbox).is_none());
}

// A lock that panics when it is taken again while held, so that reaching the
// gate from inside the gate fails the test instead of hanging it.
struct CheckedLocks;

struct CheckedLock(Mutex<()>, atomic::AtomicBool);

// SAFETY: the mutex excludes and orders the sections; the flag only turns a
// re-entry, which would block forever, into a panic.
unsafe impl RawLock for CheckedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    use std::sync::atomic::Ordering;
    let _guard = self.0.try_lock().unwrap_or_else(|_| panic!("a lock was taken again while held"));
    self.1.store(true, Ordering::SeqCst);
    section();
    self.1.store(false, Ordering::SeqCst);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    use std::sync::atomic::Ordering;
    let _guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    self.1.store(true, Ordering::SeqCst);
    section();
    self.1.store(false, Ordering::SeqCst);
    true
  }
}

impl LockFactory for CheckedLocks {
  fn new_lock(&self) -> boxed::Box<dyn RawLock> {
    boxed::Box::new(CheckedLock(Mutex::new(()), atomic::AtomicBool::new(false)))
  }
}

type Slot = Arc<OnceLock<Weak<Mailbox<Keeper>>>>;

fn priority_mailbox(
  priority: impl Fn(&Slot, &Message) -> MessagePriority + Send + Sync + 'static,
) -> (Arc<Mailbox<Keeper>>, Slot) {
  let slot: Slot = Arc::new(OnceLock::new());
  let seen = Arc::clone(&slot);
  let queue = Arc::new(PriorityQueue::new(move |message| priority(&seen, message), true, &CheckedLocks));
  let mailbox = Arc::new(Mailbox::new(Keeper::default(), queue, RunLimits::new(Throughput::new(5))));
  slot.set(Arc::downgrade(&mailbox)).expect("set once");
  (mailbox, slot)
}

// Invariant I16: the priority function is user code and runs outside the
// gate. Here it reaches the same mailbox's gate, which would panic inside it.
#[test]
fn the_priority_function_runs_outside_the_gate() {
  let (mailbox, _slot) = priority_mailbox(|slot, message| {
    let mailbox = slot.get().and_then(Weak::upgrade).expect("the mailbox");
    assert!(mailbox.has_cell());
    MessagePriority::new(*message.downcast_ref::<u32>().expect("a u32") as i32)
  });

  assert!(mailbox.enqueue(envelope(2)).is_ok());
  assert!(mailbox.enqueue(envelope(1)).is_ok());

  assert_eq!(mailbox.shared_queue().drain().iter().map(number).collect::<Vec<_>>(), [1, 2]);
}

// A payload whose drop reaches the mailbox it was sent to.
struct ReachesTheGate(Slot, Arc<atomic::AtomicBool>);

impl Drop for ReachesTheGate {
  fn drop(&mut self) {
    if let Some(mailbox) = self.0.get().and_then(Weak::upgrade) {
      self.1.store(mailbox.has_cell(), atomic::Ordering::SeqCst);
    }
  }
}

// Invariant I16, the drop clause: when the priority function panics, the
// envelope is dropped outside the gate, so a drop that reaches the gate runs.
#[test]
fn an_envelope_is_dropped_outside_the_gate_when_the_priority_function_panics() {
  let (mailbox, slot) = priority_mailbox(|_, _| panic!("the priority function fails"));
  let dropped = Arc::new(atomic::AtomicBool::new(false));
  let root = RootActorPath::new(Address::new("fraktor", "mailbox-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  let payload = ReachesTheGate(Arc::clone(&slot), Arc::clone(&dropped));
  let sent = Envelope::new(actor.clone(), Message::new(payload), actor);

  let unwound = std_panic::catch_unwind(std_panic::AssertUnwindSafe(|| mailbox.enqueue(sent).is_ok()));

  assert!(unwound.is_err());
  assert!(dropped.load(std::sync::atomic::Ordering::SeqCst), "the drop reached the gate");
  assert!(!mailbox.has_messages());
}

#[test]
fn send_first_schedules_mailbox_on_partial_bounded_enqueue_and_skips_when_all_refused() {
  let manual = Arc::new(ManualExecutor::new(0, None, &CheckedLocks));
  let queue = Arc::new(BoundedQueue::new(2, &CheckedLocks));
  let mailbox = Arc::new(Mailbox::for_actor(
    queue,
    RunLimits::new(Throughput::new(5)),
    Arc::downgrade(&manual),
    Mailbox::<Keeper>::recording_refused_route(),
  ));
  mailbox.install_cell(Keeper::default());
  assert!(mailbox.enqueue(envelope(10)).is_ok());
  assert!(ManualExecutor::pop(&manual).is_none(), "enqueue alone does not schedule the mailbox");

  let refused =
    Mailbox::send_first(&mailbox, vec![envelope(1), envelope(2)]).expect_err("partial enqueue returns victims");
  assert_eq!(refused.iter().map(number).collect::<Vec<_>>(), [1]);
  assert!(ManualExecutor::pop(&manual).is_some(), "partial send_first must schedule the mailbox");
  assert_eq!(mailbox.shared_queue().drain().iter().map(number).collect::<Vec<_>>(), [2, 10]);

  let manual_full = Arc::new(ManualExecutor::new(0, None, &CheckedLocks));
  let queue_full = Arc::new(BoundedQueue::new(1, &CheckedLocks));
  let mailbox_full = Arc::new(Mailbox::for_actor(
    queue_full,
    RunLimits::new(Throughput::new(5)),
    Arc::downgrade(&manual_full),
    Mailbox::<Keeper>::recording_refused_route(),
  ));
  mailbox_full.install_cell(Keeper::default());
  assert!(mailbox_full.enqueue(envelope(10)).is_ok());

  let refused_all =
    Mailbox::send_first(&mailbox_full, vec![envelope(1), envelope(2)]).expect_err("full queue refuses all");
  assert_eq!(refused_all.iter().map(number).collect::<Vec<_>>(), [2, 1]);
  assert!(ManualExecutor::pop(&manual_full).is_none(), "send_first must not schedule when nothing was enqueued");
}

mod routed_startup_mbt_test {
  use portable_atomic::{AtomicBool, Ordering};
  use quint_connect::{
    runner::{run_test, Config, RunConfig},
    Driver, Result, State, Step,
  };
  use serde::Deserialize;

  use super::*;
  use crate::kernel::tests::{assert_all_rejected, rejected_as_named};

  #[derive(Clone, Copy, PartialEq, Eq)]
  enum Mode {
    Current,
    IgnoreCreate,
    StaleBufferChoice,
  }

  struct StartupDriver {
    dispatcher: Arc<ManualExecutor<Keeper>>,
    head: Arc<Mailbox<Keeper>>,
    buffering: AtomicBool,
    pending: Option<Envelope>,
    delivered: Vec<u32>,
    mode: Mode,
  }

  impl StartupDriver {
    fn new(mode: Mode) -> Self {
      let dispatcher = Arc::new(ManualExecutor::new(1, None, &SpinLockFactory));
      let head = Mailbox::for_actor(
        unbounded(),
        RunLimits::new(Throughput::new(5)),
        Arc::downgrade(&dispatcher),
        Mailbox::<Keeper>::recording_refused_route(),
      )
      .with_deferred_start(true);
      head.mark_routing_head();
      head.install_cell(Keeper::default());
      Self {
        dispatcher,
        head: Arc::new(head),
        buffering: AtomicBool::new(true),
        pending: None,
        delivered: Vec::new(),
        mode,
      }
    }

    fn send(&mut self, value: u32) -> Result<()> {
      let envelope = envelope(value);
      let outcome = if self.mode == Mode::IgnoreCreate && value == 1 {
        assert!(self.head.is_started() && !self.head.has_messages() && !self.head.status.is_scheduled());
        self.buffering.store(false, Ordering::Release);
        Ok(Some(envelope))
      } else {
        Mailbox::send_for_routing(&self.head, &self.buffering, envelope).map(|(to_route, _)| to_route)
      };
      self.record(outcome)
    }

    fn drain_head(&mut self) {
      let run = ManualExecutor::pop_run(&self.dispatcher).expect("the head is scheduled");
      assert!(matches!(run.run(&mut (), None).outcome, RunOutcome::Idle));
      let delivered = self.head.with_cell_mut(|cell| mem::take(&mut cell.handled)).expect("head cell");
      self.delivered.extend(delivered);
    }

    fn finish_send(&mut self) -> Result<()> {
      let envelope = self.pending.take().expect("a sender has reached the buffering path");
      let outcome = if self.mode == Mode::StaleBufferChoice {
        Mailbox::send(&self.head, envelope).map(|_| None)
      } else {
        Mailbox::send_after_routing_check(&self.head, &self.buffering, envelope).map(|(to_route, _)| to_route)
      };
      self.record(outcome)
    }

    fn record(&mut self, outcome: result::Result<Option<Envelope>, super::super::Refused>) -> Result<()> {
      if let Some(routed) = outcome.map_err(|_| io::Error::other("head refused a message"))? {
        self.delivered.push(number(&routed));
      }
      Ok(())
    }
  }

  #[derive(Debug, Deserialize, PartialEq, Eq)]
  struct Snapshot {
    router: RouterState,
    pending: bool,
  }

  #[derive(Debug, Deserialize, PartialEq, Eq)]
  struct RouterState {
    pointed: bool,
    creating: bool,
    open: bool,
    buffered: usize,
    delivered: Vec<u32>,
  }

  impl State<StartupDriver> for Snapshot {
    fn from_driver(driver: &StartupDriver) -> Result<Self> {
      Ok(Self {
        router: RouterState {
          pointed: driver.head.is_started(),
          creating: driver.head.has_system_messages(),
          open: !driver.buffering.load(Ordering::Acquire),
          buffered: driver.head.number_of_messages(),
          delivered: driver.delivered.clone(),
        },
        pending: driver.pending.is_some(),
      })
    }
  }

  impl ReplayDriver for StartupDriver {
    type State = Snapshot;

    fn step(&mut self, step: &dyn StepView) -> Result<()> {
      match step.action_taken() {
        | "init" => *self = Self::new(self.mode),
        | "beginSend" => {
          assert!(!self.head.is_started());
          self.pending = Some(envelope(3));
        },
        | "point" => assert!(self.head.point()),
        | "sendBeforeCreate" => self.send(1)?,
        | "drainHead" => self.drain_head(),
        | "sendAfterDrain" => self.send(2)?,
        | "finishSend" => self.finish_send()?,
        | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
      }
      Ok(())
    }

    fn observe_state(&self) -> Result<Self::State> {
      State::from_driver(self)
    }
  }

  impl Driver for StartupDriver {
    type State = Snapshot;

    fn step(&mut self, step: &Step) -> Result<()> {
      ReplayDriver::step(self, step)
    }
  }

  fn replay<D: Driver + ReplayDriver<State = <D as Driver>::State>>(driver: D) -> Result<()> {
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(
          env!("CARGO_MANIFEST_DIR"),
          &(Config {
            test_name: "startupHandoffTest".into(),
            gen_config: RunConfig {
              spec: "../../crates/actor/kernel/specs/impl/routed_startup_impl.qnt".into(),
              main: None,
              init: None,
              step: None,
              max_samples: Some(1),
              max_steps: Some(6),
              seed: "0x483".into(),
            },
          }),
          driver,
        )
      } else {
        run_test(
          driver,
          Config {
            test_name: "startupHandoffTest".into(),
            gen_config: RunConfig {
              spec: "../../crates/actor/kernel/specs/impl/routed_startup_impl.qnt".into(),
              main: None,
              init: None,
              step: None,
              max_samples: Some(1),
              max_steps: Some(6),
              seed: "0x483".into(),
            },
          },
        )
      }
    }
  }

  #[test]
  fn enqueue_before_scheduling_invalidates_an_older_empty_observation() {
    let mut driver = StartupDriver::new(Mode::Current);
    Mailbox::start(&driver.head, || {}, |mailbox| assert!(Mailbox::schedule(mailbox).is_none()));
    driver.drain_head();
    let empty_at = driver.head.empty_routing_queue_at(&driver.buffering).expect("empty started head");
    assert!(driver.head.enqueue(envelope(1)).is_ok());
    assert!(!driver.head.status.is_scheduled());
    assert!(!driver.head.open_routing_at(&driver.buffering, empty_at));
  }

  #[test]
  #[ignore = "requires quint CLI on PATH; run via quint job"]
  fn routed_startup_matches_quint() -> Result<()> {
    replay(StartupDriver::new(Mode::Current))
  }

  #[test]
  #[ignore = "requires quint CLI on PATH; run via quint job"]
  fn routed_startup_detects_both_pre_fix_paths() {
    // Each pre-fix path must diverge from the trace on what it delivers, at
    // the step it changes (#979).
    assert_all_rejected([
      rejected_as_named(
        "ignore-create",
        StartupDriver::new(Mode::IgnoreCreate),
        Some("sendBeforeCreate"),
        |model, rust| model.router.delivered != rust.router.delivered,
        replay,
      ),
      rejected_as_named(
        "stale-buffer-choice",
        StartupDriver::new(Mode::StaleBufferChoice),
        Some("finishSend"),
        |model, rust| model.router.delivered != rust.router.delivered,
        replay,
      ),
    ]);
  }
}

impl super::Refused {
  pub(crate) fn into_one(self) -> Envelope {
    match self {
      | Self::Closed(envelope) | Self::Full(envelope) | Self::TimedOut(envelope) => envelope,
      | Self::Late(mut envelopes) => {
        assert_eq!(envelopes.len(), 1, "expected a single refused envelope, got {}", envelopes.len());
        envelopes.pop().expect("len is 1")
      },
    }
  }

  pub(crate) fn into_vec(self) -> Vec<Envelope> {
    match self {
      | Self::Closed(envelope) | Self::Full(envelope) | Self::TimedOut(envelope) => vec![envelope],
      | Self::Late(envelopes) => envelopes.into_inner(),
    }
  }
}

// The ways the tests make and read a mailbox. A mailbox of an actor is made
// with `Mailbox::for_actor`, which names its dispatcher.
impl<C: MailboxCell> Mailbox<C> {
  /// Does both steps of a guardian at the queue of an attached actor at once: makes the queue,
  /// and hands on what was kept without a run for any of it.
  pub(crate) fn build_unstarted_queue(
    self: &Arc<Self>,
    owner: &ActorRef,
    refused: impl FnMut(super::Refused),
    failed: impl FnMut(PanicPayload),
  ) -> Moved {
    let creation_failure = self.make_unstarted_queue(owner);
    Moved::new(creation_failure, Self::hand_on_kept(self, |_| {}, refused, failed))
  }

  /// Does the first step of [`close`](Self::close) and no more, as a thread that closes the
  /// mailbox has done for a moment.
  pub(crate) fn begin_to_close(&self) {
    assert!(self.status.become_closed(), "nobody else closes the mailbox");
  }

  /// Reads the actor in its slot, or returns `None` when it is out or closed.
  pub(crate) fn with_cell<R>(&self, read: impl FnOnce(&C) -> R) -> Option<R> {
    self.with_cell_in_slot(|cell| read(cell))
  }

  /// Changes the actor in its slot, or returns `None` when it is out or
  /// closed.
  pub(crate) fn with_cell_mut<R>(&self, change: impl FnOnce(&mut C) -> R) -> Option<R> {
    self.with_cell_in_slot(change)
  }

  /// Returns the queue behind the mailbox.
  pub(crate) fn shared_queue(&self) -> &dyn MessageQueue {
    let MailboxQueue::Shared { queue, .. } = &self.queue else { panic!("the mailbox has a queue of its own") };
    &**queue
  }

  /// Creates the mailbox of `cell` with a queue of its own and no way back to
  /// a dispatcher. Closing the mailbox takes what the queue still holds.
  pub(crate) fn new(cell: C, queue: Arc<dyn MessageQueue>, limits: RunLimits) -> Self {
    Self::with_queue(
      Some(cell),
      MailboxQueue::shared(queue),
      None,
      limits,
      Weak::new(),
      Self::recording_refused_route(),
    )
  }

  /// Creates the mailbox of `cell` in `team`. Closing the mailbox leaves the
  /// queue to the rest of the team.
  pub(crate) fn of_team(cell: C, team: Arc<BalancingTeam<C>>, limits: RunLimits) -> Self {
    Self::with_queue(
      Some(cell),
      MailboxQueue::shared(Arc::clone(team.queue())),
      Some(team),
      limits,
      Weak::new(),
      Self::recording_refused_route(),
    )
  }

  /// Builds the refused route these tests hand to `with_queue`: the mailbox
  /// runs it on the sender's thread when it turns an envelope away, and it
  /// records the refused envelope so the test can see it. Issue #296 makes
  /// the route a required argument of `with_queue` and `for_actor` (design
  /// section 4.1); a unit test passes a recorder where production passes the
  /// dead letter route.
  pub(crate) fn recording_refused_route() -> Arc<RefusedRoute> {
    let refused: Arc<Mutex<Vec<Envelope>>> = Arc::new(Mutex::new(Vec::new()));
    Arc::new(move |envelope: Envelope, _| {
      refused.lock().unwrap().push(envelope);
    })
  }

  /// Returns the status word of the mailbox, for a replay that moves it
  /// step by step (`mailbox/scheduling_mbt_test.rs`).
  pub(crate) fn status_for_replay(&self) -> &super::MailboxStatus {
    &self.status
  }

  /// Returns copies of the system messages that wait, in the order they
  /// arrived. It takes them off the list and puts the same nodes back, so the
  /// front stays what it was, and nobody else may use the mailbox meanwhile.
  pub(crate) fn queued_system_messages(&self) -> Vec<SystemMessage> {
    let mut nodes: Vec<_> = self.system.take().collect();
    nodes.reverse();
    let put_back = |node: Box<ListNode<SystemMessage>>| {
      let waiting = node.value.clone();
      let published = self.system.publish(self.system.link(node));
      assert!(matches!(published, ControlFlow::Break(Ok(()))), "somebody else uses the list");
      waiting
    };
    nodes.into_iter().map(put_back).collect()
  }

  /// Leaves `message` alone on the list, in place of what waits there.
  pub(crate) fn replace_system_messages(&self, message: SystemMessage) {
    drop(self.system.take());
    assert!(self.system.push(message).is_ok(), "the mailbox is open");
  }

  /// Takes the actor out of its slot, panicking when it is absent.
  pub(crate) fn take_cell(&self) -> boxed::Box<Seat<C>> {
    let super::AcquireCell::Acquired(cell) = self.acquire_cell_for_run() else {
      panic!("two runs of one mailbox at once (invariant I1)");
    };
    cell
  }
}

/// Proves #2885: when a sender passes the open-mailbox check on a `LoggerQueue`
/// (`closes_on_drain() == false`) and finishes enqueueing after `close()`
/// completes, `Mailbox::offer` returns `Offer::LateDrained` / `Refused::Late`
/// and `route_refused_all` flushes the log event through the logger fallback
/// instead of routing it to dead letters (`LoggerMailbox.scala:52-74`).
#[test]
fn late_drained_logger_queue_envelope_flushes_instead_of_dead_letters() {
  use alloc::string::{String, ToString};
  use core::any::Any;

  use crate::kernel::actor::logging::{EventSink, Info, LogEvent, LogLevel};
  use crate::kernel::dispatch::message_queue::LoggerQueue;
  use crate::kernel::message::Message;

  struct HeldLoggerQueue {
    inner: LoggerQueue,
    entered: Mutex<mpsc::Sender<()>>,
    release: Mutex<mpsc::Receiver<()>>,
  }

  impl MessageQueue for HeldLoggerQueue {
    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
      self.entered.lock().unwrap().send(()).expect("test waits for sender");
      self.release.lock().unwrap().recv().expect("test releases sender");
      self.inner.enqueue_classified(envelope)
    }

    fn dequeue(&self) -> Option<Envelope> {
      self.inner.dequeue()
    }

    fn has_messages(&self) -> bool {
      self.inner.has_messages()
    }

    fn number_of_messages(&self) -> usize {
      self.inner.number_of_messages()
    }

    fn drain(&self) -> Vec<Envelope> {
      self.inner.drain()
    }

    fn closes_on_drain(&self) -> bool {
      self.inner.closes_on_drain()
    }
  }

  struct RecordingSink(Arc<Mutex<Vec<String>>>);
  impl EventSink for RecordingSink {
    fn publish(&self, event: &dyn LogEvent) {
      self.0.lock().unwrap().push(event.message().unwrap_or_default().to_string());
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
      self
    }
  }

  let (entered_tx, entered) = mpsc::channel();
  let (release, release_rx) = mpsc::channel();
  let queue = Arc::new(HeldLoggerQueue {
    inner: LoggerQueue::new(&SpinLockFactory),
    entered: Mutex::new(entered_tx),
    release: Mutex::new(release_rx),
  });
  assert!(!queue.closes_on_drain(), "LoggerQueue uses closes_on_drain() == false");

  let dead_letters: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let dl_recorder = Arc::clone(&dead_letters);
  let refused_route: Arc<RefusedRoute> = Arc::new(move |env: Envelope, _| {
    if let Some(info) = env.message().downcast_ref::<Info>() {
      dl_recorder.lock().unwrap().push(info.message().unwrap_or_default().to_string());
    }
  });

  let flushed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::new(RecordingSink(Arc::clone(&flushed)));
  let late_route: Arc<dyn Fn(Vec<Envelope>) + Send + Sync> = Arc::new(move |envelopes: Vec<Envelope>| {
    LoggerQueue::flush_envelopes(DropOneByOne(envelopes), Some(LogLevel::Info), Some(sink.as_ref()));
  });

  let mailbox = Arc::new(
    Mailbox::<Keeper>::for_actor(queue, RunLimits::new(Throughput::new(1)), Weak::new(), refused_route)
      .with_logger_queue(true)
      .with_late_drain_route(late_route),
  );
  let root = RootActorPath::new(Address::new("fraktor", "logger-late-test"));
  let recipient = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));

  // Start a sender that passes the open-mailbox check and pauses inside `LoggerQueue`.
  let held_mailbox = Arc::clone(&mailbox);
  let held_recipient = recipient.clone();
  let held_sender = thread::spawn(move || {
    let env = Envelope::new(
      held_recipient.no_sender(),
      Message::new(Info::new(String::from("src"), 0, "late-log")),
      held_recipient.clone(),
    );
    let refused = held_mailbox.enqueue(env).expect_err("late enqueue after close must be drained");
    held_mailbox.route_refused_all(refused, &held_recipient);
  });

  entered.recv_timeout(dilated(Duration::from_secs(5))).expect("sender reached LoggerQueue");

  // Close the mailbox while the sender is paused inside `enqueue_classified`.
  let drained = mailbox.close();
  assert!(drained.messages.is_empty());

  // Release the held sender so its enqueue finishes after close() completed.
  release.send(()).expect("release held sender");
  held_sender.join().expect("held sender finished");

  assert_eq!(
    *flushed.lock().unwrap(),
    [String::from("late-log")],
    "LateDrained log event on LoggerQueue must flush via logger fallback"
  );
  assert!(
    dead_letters.lock().unwrap().is_empty(),
    "LateDrained log event on LoggerQueue must not be routed to dead letters"
  );

  // A subsequent send after close() takes the Offer::Closed path -> dead letters.
  let closed_env = Envelope::new(
    recipient.no_sender(),
    Message::new(Info::new(String::from("src"), 0, "after-close")),
    recipient.clone(),
  );
  let closed_refused = mailbox.enqueue(closed_env).expect_err("send after close must be refused");
  mailbox.route_refused_all(closed_refused, &recipient);
  assert_eq!(
    *dead_letters.lock().unwrap(),
    [String::from("after-close")],
    "Offer::Closed on closed logger mailbox still routes to dead letters"
  );
}

/// A non-closing custom queue that holds a sender before the append and panics
/// right after it.
struct PanickingCustomQueue {
  inner: Mutex<Vec<Envelope>>,
  entered: Mutex<mpsc::Sender<()>>,
  release: Mutex<mpsc::Receiver<()>>,
}

impl PanickingCustomQueue {
  /// Returns the queue, what reports that a sender is inside, and what lets it
  /// go on.
  fn held() -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered_tx, entered) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let queue =
      Self { inner: Mutex::new(Vec::new()), entered: Mutex::new(entered_tx), release: Mutex::new(release_rx) };
    (Arc::new(queue), entered, release)
  }
}

impl MessageQueue for PanickingCustomQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.entered.lock().unwrap().send(()).expect("test waits for sender");
    self.release.lock().unwrap().recv().expect("test releases sender");
    self.inner.lock().unwrap().push(envelope.into_envelope());
    panic!("custom queue panicked after appending late envelope");
  }

  fn dequeue(&self) -> Option<Envelope> {
    let mut guard = self.inner.lock().unwrap();
    if guard.is_empty() {
      None
    } else {
      Some(guard.remove(0))
    }
  }

  fn has_messages(&self) -> bool {
    !self.inner.lock().unwrap().is_empty()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.lock().unwrap().len()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.lock().unwrap().drain(..).collect()
  }

  fn closes_on_drain(&self) -> bool {
    false
  }
}

/// Proves #2881: when a non-closing custom queue (`closes_on_drain() == false`)
/// appends an envelope while `close()` completes concurrently and then panics
/// before returning from `enqueue_classified`, `Mailbox::offer` runs unwind-safe
/// late-enqueue cleanup so no envelope remains on the already-closed queue.
#[test]
fn non_closing_queue_panic_after_close_drains_late_envelope_in_offer() {
  use std::panic::{catch_unwind, AssertUnwindSafe};

  let (queue, entered, release) = PanickingCustomQueue::held();
  assert!(!queue.closes_on_drain(), "custom queue does not close on drain");

  let routed: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
  let routed_recorder = Arc::clone(&routed);
  let refused_route: Arc<RefusedRoute> = Arc::new(move |env: Envelope, _| {
    if let Some(value) = env.message().downcast_ref::<u32>() {
      routed_recorder.lock().unwrap().push(*value);
    }
  });

  let mailbox = Arc::new(Mailbox::<Keeper>::for_actor(
    Arc::clone(&queue) as Arc<dyn MessageQueue>,
    RunLimits::new(Throughput::new(1)),
    Weak::new(),
    refused_route,
  ));
  let root = RootActorPath::new(Address::new("fraktor", "late-unwind-test"));
  let recipient = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));

  let held_mailbox = Arc::clone(&mailbox);
  let held_recipient = recipient;
  let held_sender = thread::spawn(move || {
    let env = held_mailbox
      .addressed(Envelope::without_recipient(Message::new(42_u32), held_recipient.no_sender()), &held_recipient);
    catch_unwind(AssertUnwindSafe(|| {
      drop(held_mailbox.offer(env, |_| false));
    }))
  });

  entered.recv_timeout(dilated(Duration::from_secs(5))).expect("sender entered custom queue");

  let drained = mailbox.close();
  assert!(drained.messages.is_empty(), "close() completed before late append");

  release.send(()).expect("release sender to append and panic");
  let outcome = held_sender.join().expect("sender thread joined");
  assert!(outcome.is_err(), "panic from enqueue_classified must still propagate");
  assert!(!queue.has_messages(), "late-enqueued envelope must be drained on unwind");
  assert_eq!(*routed.lock().unwrap(), [42_u32], "drained late envelope must be routed to dead letters");
}

/// A sender that addresses its envelope before the guardian has built the real
/// queue sees the buffer, which closes on its drain. The real queue may not
/// (#2881): what its unwind cleanup drains must still name the recipient, since
/// the dead letter route drops an envelope that names none.
#[test]
fn envelope_addressed_before_a_non_closing_queue_is_built_keeps_its_recipient_on_unwind() {
  use std::panic::{catch_unwind, AssertUnwindSafe};

  let (queue, entered, release) = PanickingCustomQueue::held();
  let real = Arc::clone(&queue) as Arc<dyn MessageQueue>;
  let unstarted = Arc::new(UnstartedQueue::new(Box::new(move || Arc::clone(&real)), &SpinLockFactory));

  let routed = Arc::new(Mutex::new(Vec::new()));
  let recorder = Arc::clone(&routed);
  let refused_route: Arc<RefusedRoute> = Arc::new(move |refused: Envelope, _| {
    recorder.lock().unwrap().push((number(&refused), refused.into_parts().0));
  });
  let mailbox = Arc::new(
    Mailbox::<Keeper>::for_actor(
      Arc::new(Arc::clone(&unstarted)),
      RunLimits::new(Throughput::new(1)),
      Weak::new(),
      refused_route,
    )
    .with_unstarted_queue(Arc::clone(&unstarted)),
  );
  let root = RootActorPath::new(Address::new("fraktor", "late-unwind-unstarted-test"));
  let recipient = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));

  assert!(unstarted.closes_on_drain(), "the buffer closes on its drain");
  let sent = mailbox.addressed(Envelope::without_recipient(Message::new(42_u32), recipient.no_sender()), &recipient);
  assert!(mailbox
    .build_unstarted_queue(&ActorRef::ignore(), |_| panic!("nothing was kept"), |_| {})
    .creation_failure
    .is_none());
  assert!(!unstarted.closes_on_drain(), "the real queue does not close on its drain");

  let held_mailbox = Arc::clone(&mailbox);
  let held_sender = thread::spawn(move || catch_unwind(AssertUnwindSafe(|| drop(held_mailbox.enqueue(sent)))));
  entered.recv_timeout(dilated(Duration::from_secs(5))).expect("sender entered custom queue");
  assert!(mailbox.close().messages.is_empty(), "close() completed before late append");
  release.send(()).expect("release sender to append and panic");

  assert!(held_sender.join().expect("sender thread joined").is_err(), "the panic of the queue still propagates");
  assert!(!queue.has_messages(), "late-enqueued envelope must be drained on unwind");
  assert_eq!(*routed.lock().unwrap(), [(42, Some(recipient))], "the late envelope must name its recipient");
}
