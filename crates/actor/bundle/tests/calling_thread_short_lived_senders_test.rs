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

//! Many short-lived threads send to one actor of the calling-thread dispatcher
//! (`CallingThreadDispatcher.scala:80-133`, `:356-368`, #2882).

use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

const COUNTED_MAILBOX: &str = "counted-mailbox";
const LANES: usize = 8;
const GENERATIONS: usize = 60;
const MESSAGES: usize = 4;
/// The number of queues at which a first sweep starts.
const SWEEP_FROM: usize = 16;
/// What the mailbox keeps at most once no sweep runs and one more thread has sent: fewer
/// than twice the queues that the latest sweep had to leave. Those are the queues of the
/// contexts that lived when it began, a sender of each lane and the test's own thread.
const AT_REST: usize = 2 * (LANES + 1) - 1;

thread_local! {
  /// Runs when this thread next asks a queue for messages. A new sender asks first in the
  /// sweep that its registration starts.
  static AT_NEXT_LOOK: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
}

/// How many queues the mailbox keeps, now and at most, and how many it has made.
#[derive(Default)]
struct Kept {
  made: AtomicUsize,
  now: AtomicUsize,
  most: AtomicUsize,
}

struct CountedQueue {
  inner: UnboundedQueue,
  kept: Arc<Kept>,
}

impl Drop for CountedQueue {
  fn drop(&mut self) {
    self.kept.now.fetch_sub(1, Ordering::SeqCst);
  }
}

impl MessageQueue for CountedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    if let Some(look) = AT_NEXT_LOOK.take() {
      look();
    }
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
}

struct CountedFactory(Arc<Kept>);

impl MessageQueueFactory for CountedFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    self.0.made.fetch_add(1, Ordering::SeqCst);
    let now = self.0.now.fetch_add(1, Ordering::SeqCst) + 1;
    self.0.most.fetch_max(now, Ordering::SeqCst);
    Arc::new(CountedQueue { inner: UnboundedQueue::new(locks), kept: Arc::clone(&self.0) })
  }
}

/// The sender and the number of a message.
type Handled = Arc<Mutex<Vec<(usize, usize)>>>;

/// Notes the sender and the number of each message, and fails at any other one.
struct Recorder(Handled);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sent = message.downcast_ref().ok_or_else(|| ActorError::message("no sender and number"))?;
    self.0.lock().unwrap().push(*sent);
    Ok(())
  }
}

/// A system with one started actor of the calling-thread dispatcher, whose mailbox
/// counts its queues.
fn counted_actor(name: &str) -> (ActorSystem, ActorRef, Arc<Kept>, Handled) {
  let kept = Arc::new(Kept::default());
  let dispatchers = Dispatchers::with_defaults().with_config_if_absent(DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_owned(),
    kind: DispatcherKind::CallingThread,
  });
  let mut mailboxes = DispatchSettings::default();
  let factory = Arc::new(CountedFactory(Arc::clone(&kept)));
  mailboxes.set_mailbox_kind(COUNTED_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let handled = Handled::default();
  let recorded = Arc::clone(&handled);
  let actor = system.actor_of(
    Props::new(move || Recorder(Arc::clone(&recorded)))
      .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
      .with_mailbox(COUNTED_MAILBOX),
  );
  system.run_until_idle();
  (system, actor, kept, handled)
}

/// Checks that each of the `LANES * GENERATIONS` senders got its messages through, in order.
fn assert_all_handled(handled: &Handled) {
  let mut next = vec![0; LANES * GENERATIONS];
  for &(sender, number) in handled.lock().unwrap().iter() {
    assert_eq!(number, next[sender], "a message of sender {sender} is lost or out of order");
    next[sender] += 1;
  }
  assert_eq!(next, vec![MESSAGES; LANES * GENERATIONS]);
}

/// Every message arrives once, each thread's in order, although 480 threads have sent and
/// the lanes run freely. A sweep that the scheduler holds back lets the queues grow
/// meanwhile, so the number is bounded only after all of them have ended (#3393).
#[test]
fn short_lived_senders_lose_no_message_and_leave_few_queues() {
  let (mut system, actor, kept, handled) = counted_actor("CallingThreadShortLived");

  let start = Barrier::new(LANES);
  let no_sender = system.dead_letters();
  thread::scope(|lanes| {
    for lane in 0..LANES {
      let (actor, no_sender, start) = (&actor, &no_sender, &start);
      lanes.spawn(move || {
        start.wait();
        for generation in 0..GENERATIONS {
          let (actor, no_sender) = (actor.clone(), no_sender.clone());
          let sender = thread::spawn(move || {
            for number in 0..MESSAGES {
              actor.tell((lane * GENERATIONS + generation, number), no_sender.clone());
            }
          });
          sender.join().unwrap();
        }
      });
    }
  });
  assert_all_handled(&handled);

  thread::scope(|threads| threads.spawn(|| actor.tell((0_usize, MESSAGES), no_sender.clone())).join().unwrap());
  let now = kept.now.load(Ordering::SeqCst);
  assert!(now <= AT_REST, "the mailbox still keeps {now} queues, more than {AT_REST}");

  drop(system.terminate());
  system.run_until_idle();
}

/// When each generation ends before the next one sends, no sweep outlives its generation.
/// The queues then never exceed those at rest and one new queue for each lane, however the
/// scheduler orders the threads (#3393).
#[test]
fn generations_that_wait_for_each_other_keep_few_queues_at_any_time() {
  let (mut system, actor, kept, handled) = counted_actor("CallingThreadGenerations");
  let start = Barrier::new(LANES);
  let no_sender = system.dead_letters();

  for generation in 0..GENERATIONS {
    thread::scope(|threads| {
      let senders: Vec<_> = (0..LANES)
        .map(|lane| {
          let (actor, no_sender, start) = (&actor, &no_sender, &start);
          threads.spawn(move || {
            start.wait();
            for number in 0..MESSAGES {
              actor.tell((lane * GENERATIONS + generation, number), no_sender.clone());
            }
          })
        })
        .collect();
      // The end of the scope alone does not wait for the thread-local values, whose drop
      // tells the host that a thread has departed.
      for sender in senders {
        sender.join().unwrap();
      }
    });
  }
  assert_all_handled(&handled);

  let most = kept.most.load(Ordering::SeqCst);
  assert!(most <= AT_REST + LANES, "the mailbox kept {most} queues for {LANES} threads at a time");

  drop(system.terminate());
  system.run_until_idle();
}

/// The queues double at most once for each sweep that is held back, and the first sender
/// after the sweeps have ended finds few queues again (#3393).
#[test]
fn each_sweep_that_is_held_back_lets_the_queues_double_at_most_once() {
  for held in 0..=2 {
    let (mut system, actor, kept, _handled) = counted_actor("CallingThreadHeldSweeps");
    let no_sender = system.dead_letters();
    let send = || actor.tell((0_usize, 0_usize), no_sender.clone());
    let now = || kept.now.load(Ordering::SeqCst);

    thread::scope(|threads| {
      let send_once = || threads.spawn(send).join().unwrap();
      let mut releases = Vec::new();
      let mut holders = Vec::new();
      for sweep in 0..held {
        while now() < (SWEEP_FROM << sweep) - 1 {
          send_once();
        }
        let (is_held, was_held) = channel();
        let (release, released) = channel::<()>();
        holders.push(threads.spawn(move || {
          AT_NEXT_LOOK.set(Some(Box::new(move || {
            is_held.send(()).unwrap();
            released.recv().unwrap();
          })));
          send();
        }));
        was_held.recv().unwrap();
        releases.push(release);
      }
      for _ in 0..2 * (SWEEP_FROM << held) {
        send_once();
      }
      let most = kept.most.load(Ordering::SeqCst);
      assert!(most <= SWEEP_FROM << held, "{most} queues while {held} sweeps are held back");

      for release in releases {
        release.send(()).unwrap();
      }
      for holder in holders {
        holder.join().unwrap();
      }
      send_once();
    });
    assert!(now() <= AT_REST, "the mailbox still keeps {} queues after {held} held sweeps", now());

    drop(system.terminate());
    system.run_until_idle();
  }
}

/// A restart resumes the mailbox, which takes the queues of ended threads away. A
/// thread that is still there keeps its queue, and the mailbox makes no second one for
/// it (`CallingThreadDispatcher.scala:80-92`, `:356-368`).
#[test]
fn a_live_thread_keeps_its_queue_across_a_resume_that_forgets_the_ended_ones() {
  const LIVE: usize = 0;
  const ENDED: usize = 5;
  let (mut system, actor, kept, handled) = counted_actor("CallingThreadLiveSender");
  let no_sender = system.dead_letters();
  let send = |sender: usize, number: usize| actor.tell((sender, number), no_sender.clone());
  let (numbers, to_send) = channel();
  let (sent, was_sent) = channel();

  thread::scope(|threads| {
    let send = &send;
    threads.spawn(move || {
      for number in to_send {
        send(LIVE, number);
        sent.send(()).unwrap();
      }
    });
    numbers.send(0).unwrap();
    was_sent.recv().unwrap();
    let before = kept.now.load(Ordering::SeqCst);
    for sender in 1..=ENDED {
      threads.spawn(move || send(sender, 0)).join().unwrap();
    }
    assert_eq!(kept.now.load(Ordering::SeqCst), before + ENDED);
    let made = kept.made.load(Ordering::SeqCst);

    actor.tell("fail", no_sender.clone());
    system.run_until_idle();
    assert_eq!(kept.now.load(Ordering::SeqCst), before, "the queues of ended threads go, no other");

    numbers.send(1).unwrap();
    was_sent.recv().unwrap();
    assert_eq!(kept.made.load(Ordering::SeqCst), made, "the live thread got no second queue");
    drop(numbers);
  });

  let live: Vec<usize> =
    handled.lock().unwrap().iter().filter(|(by, _)| *by == LIVE).map(|(_, number)| *number).collect();
  assert_eq!(live, [0, 1]);
  drop(system.terminate());
  system.run_until_idle();
}
