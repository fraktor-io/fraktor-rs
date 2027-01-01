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

//! Unit tests for per-thread calling-thread queues (`CallingThreadDispatcher.scala:117-133`,
//! `:209-221`, `:232-246`, `:308-338`, `:349-376`, #2613).

mod calling_thread_start_order_mbt_test;
mod per_thread_queue_mbt_test;
mod per_thread_queue_overflow_mbt_test;
mod per_thread_queue_reclaim_mbt_test;
mod per_thread_queue_sweep_mbt_test;
mod start_mbt_test;

use alloc::{boxed::Box, collections::BTreeSet, string::String, sync::Arc as AllocArc, vec::Vec};
use core::{
  iter,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  panic::{self, AssertUnwindSafe},
  sync::{mpsc, Barrier, Mutex as StdMutex},
  thread::{self, ThreadId},
  time::Instant,
};

use fraktor_actor_domain::executor::CallingThreadQueueVisits;
use fraktor_actor_port::sync::LockFactory;

use super::CallingThreadQueue;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    mailbox::Mailbox,
    message_queue::{
      BoundedQueue, ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue,
      UnboundedQueue,
    },
    DispatcherConfig, DispatcherKind, Dispatchers, SystemMessage,
  },
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory},
  tests::{dilated, ChannelBoundary},
};

const CALLING_ID: &str = "calling-thread-dispatcher";

fn calling_system(name: &str) -> ActorSystem {
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Given a send from thread B while thread A runs the calling-thread actor,
/// thread B's send returns only after the actor has handled thread B's message
/// on thread B (`CallingThreadDispatcher.scala:232-246`, `:308-338`, #2613).
#[test]
fn send_from_second_thread_while_first_runs_waits_and_handles_on_second_thread() {
  struct HoldFirst {
    entered_first: mpsc::Sender<()>,
    release_first: AllocArc<StdMutex<mpsc::Receiver<()>>>,
    handled: AllocArc<StdMutex<Vec<(&'static str, ThreadId)>>>,
  }

  impl Actor for HoldFirst {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      if label == "first" {
        self.entered_first.send(()).unwrap();
        self.release_first.lock().unwrap().recv_timeout(dilated(Duration::from_secs(5))).expect("release first");
      }
      self.handled.lock().unwrap().push((label, thread::current().id()));
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadWait");
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let release_rx = AllocArc::new(StdMutex::new(release_rx));
  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system.actor_of(
    Props::new(move || HoldFirst {
      entered_first: entered_tx.clone(),
      release_first: AllocArc::clone(&release_rx),
      handled: AllocArc::clone(&handled_actor),
    })
    .with_dispatcher(CALLING_ID),
  );
  system.run_until_idle();

  let no_sender = system.dead_letters();
  let actor_a = actor.clone();
  let sender_a = no_sender.clone();
  let thread_a = thread::spawn(move || {
    let tid = thread::current().id();
    actor_a.tell("first", sender_a);
    tid
  });

  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("thread A entered receive");

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let before_b_enqueued = mailbox.number_of_messages();
  let (b_done_tx, b_done_rx) = mpsc::channel();
  let actor_b = actor.clone();
  let sender_b = no_sender;
  let handled_b = AllocArc::clone(&handled);
  let thread_b = thread::spawn(move || {
    let tid = thread::current().id();
    actor_b.tell("late", sender_b);
    let seen_after_return = handled_b.lock().unwrap().clone();
    b_done_tx.send((tid, seen_after_return)).unwrap();
  });

  // Wait until thread B has enqueued its message before asserting it stays blocked.
  let enqueue_deadline = Instant::now() + dilated(Duration::from_secs(5));
  while mailbox.number_of_messages() <= before_b_enqueued && Instant::now() < enqueue_deadline {
    thread::sleep(dilated(Duration::from_millis(1)));
  }
  assert!(mailbox.number_of_messages() > before_b_enqueued, "thread B did not enqueue while thread A held the actor");

  // Thread B must NOT return while thread A still runs the actor.
  assert!(
    b_done_rx.recv_timeout(dilated(Duration::from_millis(80))).is_err(),
    "thread B returned before thread A released the actor"
  );

  release_tx.send(()).unwrap();
  let tid_a = thread_a.join().unwrap();
  let (tid_b, seen_after_b) = b_done_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("thread B finished");
  thread_b.join().unwrap();

  assert_eq!(seen_after_b, alloc::vec![("first", tid_a), ("late", tid_b)]);
  assert_ne!(tid_a, tid_b);
}

/// Given a suspended calling-thread actor that received messages from multiple
/// senders, `resume` gathers and handles all of them on the resuming thread
/// (`CallingThreadDispatcher.scala:117-133`, `:209-221`, #2613).
#[test]
fn resume_on_suspended_calling_thread_actor_handles_all_senders_on_resuming_thread() {
  struct Recorder {
    handled: AllocArc<StdMutex<Vec<(&'static str, ThreadId)>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push((label, thread::current().id()));
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadResume");
  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system
    .actor_of(Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) }).with_dispatcher(CALLING_ID));
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  assert!(mailbox.suspend(), "suspend actor");

  let no_sender = system.dead_letters();
  let actor_a = actor.clone();
  let sender_a = no_sender.clone();
  thread::spawn(move || actor_a.tell("from-a", sender_a)).join().unwrap();

  let actor_b = actor.clone();
  thread::spawn(move || actor_b.tell("from-b", no_sender)).join().unwrap();

  assert!(handled.lock().unwrap().is_empty(), "suspended actor must not handle messages");

  let resume_tid = thread::current().id();
  assert!(mailbox.resume(), "resume actor");
  assert!(Mailbox::schedule(mailbox).is_none());

  let seen = handled.lock().unwrap().clone();
  assert_eq!(seen.len(), 2, "resume must handle messages from all senders: {seen:?}");
  assert!(
    seen.iter().all(|&(_, tid)| tid == resume_tid),
    "all gathered messages must run on resuming thread: {seen:?}"
  );
  assert!(seen.iter().any(|&(label, _)| label == "from-a"));
  assert!(seen.iter().any(|&(label, _)| label == "from-b"));
}

/// A thread that starts an actor takes over what other threads sent before.
/// Another thread may handle `Create` while the starting thread waits for its
/// turn. The starting thread still handles the messages it has taken over, as
/// `runQueue` handles the system messages and this thread's queue once it has
/// the lock (`CallingThreadDispatcher.scala:258-338`, #2613).
#[test]
fn a_message_sent_before_the_start_arrives_when_another_thread_handles_create() {
  struct Recorder(mpsc::Sender<ThreadId>);
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.0.send(thread::current().id()).expect("the test listens");
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadStart");
  let (handled, received) = mpsc::channel();
  let actor = system.actor_of(Props::new(move || Recorder(handled.clone())).with_dispatcher(CALLING_ID));
  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  assert!(!mailbox.is_started(), "nobody has driven the system, so the actor waits for its start");

  let (early, sender) = (actor.clone(), system.dead_letters());
  thread::spawn(move || early.tell("early", sender)).join().expect("the message waits for the start");
  let failed = mailbox.build_unstarted_queue(&ActorRef::ignore(), |_| panic!("the queue takes the message"), |_| {});
  assert!(failed.creation_failure.is_none(), "the queue is built");
  assert!(mailbox.point(), "this thread starts the actor");

  let (reserved, may_attach) = mpsc::channel();
  let rival = Arc::clone(mailbox);
  let other = thread::spawn(move || {
    let run = Mailbox::try_schedule(&rival).expect("`Create` waits for a run");
    reserved.send(()).expect("the starting thread waits");
    thread::sleep(dilated(Duration::from_millis(50)));
    assert!(rival.has_system_messages(), "`Create` still waits while the starting thread attaches the actor");
    run.hand_over();
  });
  may_attach.recv_timeout(dilated(Duration::from_secs(5))).expect("the other thread has reserved the run");
  assert!(Mailbox::attach(mailbox).is_none());
  other.join().expect("the other thread handles `Create`");

  assert_eq!(received.try_recv(), Ok(thread::current().id()), "the starting thread handles the message");
  system.run_until_idle();
  assert!(received.try_recv().is_err(), "the message arrives once");
}

#[test]
fn gather_other_threads_preserves_messages_when_bounded_own_queue_is_full() {
  let system = calling_system("CallingPerThreadBoundedGather");
  let sender = system.dead_letters();
  let current_key = AllocArc::new(AtomicUsize::new(1));
  let key_fn_ref = AllocArc::clone(&current_key);
  let locks = SpinLockFactory;
  let make_bounded = || -> Arc<dyn MessageQueue> {
    Arc::from(Box::new(BoundedQueue::new(1, &SpinLockFactory)) as Box<dyn MessageQueue>)
  };
  let queue = CallingThreadQueue::with_initial(
    make_bounded(),
    Box::new(make_bounded),
    Arc::from(Box::new(move || key_fn_ref.load(Ordering::Relaxed)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &locks,
  );

  current_key.store(1, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("t1-msg"), sender.clone())).is_ok());
  current_key.store(2, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("t2-msg"), sender)).is_ok());

  current_key.store(1, Ordering::Relaxed);
  queue.gather_other_threads();

  assert_eq!(queue.number_of_messages(), 2);
  let first = queue.dequeue().expect("first dequeued");
  let second = queue.dequeue().expect("second dequeued from overflow");
  assert_eq!(*first.message().downcast_ref::<&'static str>().unwrap(), "t1-msg");
  assert_eq!(*second.message().downcast_ref::<&'static str>().unwrap(), "t2-msg");
  assert!(!queue.has_messages());
}

/// Given thread 1 has reserved the mailbox's scheduled bit but has not yet
/// acquired `ctd_lock`, a concurrent send from thread 2 must wait instead of
/// returning early and stranding thread 2's message
/// (`CallingThreadDispatcher.scala:286-308`).
#[test]
fn send_waits_for_reserved_calling_thread_run_before_ctd_lock_acquired() {
  struct Recorder {
    handled: AllocArc<StdMutex<Vec<(&'static str, ThreadId)>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push((label, thread::current().id()));
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadReservedRun");
  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system
    .actor_of(Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) }).with_dispatcher(CALLING_ID));
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let no_sender = system.dead_letters();
  let t1_tid = thread::current().id();

  // Simulate T1 enqueueing and reserving the scheduled bit, then pausing
  // before entering `hand_over` / acquiring `ctd_lock`.
  assert!(mailbox.enqueue(Envelope::new(no_sender.clone(), Message::new("from-t1"), actor.clone())).is_ok());
  let reserved_run = Mailbox::try_schedule(mailbox).expect("T1 reserves scheduled bit");
  let before_t2_enqueued = mailbox.number_of_messages();

  let (t2_done_tx, t2_done_rx) = mpsc::channel();
  let actor_t2 = actor.clone();
  let sender_t2 = no_sender;
  let t2 = thread::spawn(move || {
    let tid = thread::current().id();
    actor_t2.tell("from-t2", sender_t2);
    t2_done_tx.send(tid).unwrap();
  });

  // Wait until T2 has enqueued before asserting it remains blocked.
  let enqueue_deadline = Instant::now() + dilated(Duration::from_secs(5));
  while mailbox.number_of_messages() <= before_t2_enqueued && Instant::now() < enqueue_deadline {
    thread::sleep(dilated(Duration::from_millis(1)));
  }
  assert!(mailbox.number_of_messages() > before_t2_enqueued, "thread 2 did not enqueue while T1 held the reserved run");

  // T2 must wait while T1's reserved run has not completed.
  assert!(
    t2_done_rx.recv_timeout(dilated(Duration::from_millis(80))).is_err(),
    "thread 2 returned early while thread 1 held the reserved calling-thread run"
  );

  // T1 now runs its reserved run (draining only T1's own queue).
  assert!(reserved_run.hand_over().is_none());

  let t2_tid = t2_done_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("thread 2 finished");
  t2.join().unwrap();

  let seen = handled.lock().unwrap().clone();
  assert_eq!(seen, alloc::vec![("from-t1", t1_tid), ("from-t2", t2_tid)]);
  assert_ne!(t1_tid, t2_tid);
}

/// Concurrent sends racing with `resume` must never strand a message: every
/// message is either gathered and processed by the resuming thread or
/// processed by the sending thread after suspension ends
/// (`CallingThreadDispatcher.scala:192-224`).
#[test]
fn concurrent_send_racing_with_resume_never_strands_messages() {
  struct Counter {
    handled: AllocArc<StdMutex<Vec<usize>>>,
  }
  impl Actor for Counter {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let value = *message.downcast_ref::<usize>().expect("usize");
      self.handled.lock().unwrap().push(value);
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadResumeRace");
  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system
    .actor_of(Props::new(move || Counter { handled: AllocArc::clone(&handled_actor) }).with_dispatcher(CALLING_ID));
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let no_sender = system.dead_letters();
  const ROUNDS: usize = 64;

  for round in 0..ROUNDS {
    assert!(mailbox.suspend(), "suspend round {round}");
    let barrier = AllocArc::new(Barrier::new(2));
    let sender_barrier = AllocArc::clone(&barrier);
    let actor_s = actor.clone();
    let sender_s = no_sender.clone();
    let sender = thread::spawn(move || {
      sender_barrier.wait();
      actor_s.tell(round, sender_s);
    });
    barrier.wait();
    assert!(mailbox.resume(), "resume round {round}");
    assert!(Mailbox::schedule(mailbox).is_none());
    sender.join().unwrap();

    let seen = handled.lock().unwrap();
    assert_eq!(seen.len(), round + 1, "message from round {round} was stranded: {seen:?}");
    assert_eq!(seen[round], round);
  }
}

/// During `resume`, `gather_other_threads` must invoke user-defined
/// `MessageQueue::classify` callbacks outside any mailbox lock so a reentrant
/// send back to the same actor cannot deadlock (invariant I16, #2528).
#[test]
fn resume_with_reentrant_priority_classify_callback_does_not_deadlock() {
  struct ReentrantPriorityFactory {
    target: AllocArc<StdMutex<Option<(ActorRef, ActorRef)>>>,
    trigger_on_resume: AllocArc<AtomicBool>,
  }

  impl MessageQueueFactory for ReentrantPriorityFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      let target = AllocArc::clone(&self.target);
      let trigger = AllocArc::clone(&self.trigger_on_resume);
      Arc::from(Box::new(PriorityQueue::new(
        move |message| {
          if let Some(&label) = message.downcast_ref::<&'static str>() {
            if label == "from-other" && trigger.swap(false, Ordering::SeqCst) {
              if let Some((actor, sender)) = target.lock().unwrap().clone() {
                actor.tell("reentrant-from-classify", sender);
              }
            }
          }
          MessagePriority::new(0)
        },
        false,
        locks,
      )) as Box<dyn MessageQueue>)
    }
  }

  struct Recorder {
    handled: AllocArc<StdMutex<Vec<&'static str>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push(label);
      Ok(())
    }
  }

  const PRIORITY_MAILBOX: &str = "reentrant-priority-mailbox";
  let target = AllocArc::new(StdMutex::new(None));
  let trigger_on_resume = AllocArc::new(AtomicBool::new(false));
  let factory = Arc::new(ReentrantPriorityFactory {
    target: AllocArc::clone(&target),
    trigger_on_resume: AllocArc::clone(&trigger_on_resume),
  });
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let mut mailboxes = DispatchSettings::default();
  mailboxes.set_mailbox_kind(PRIORITY_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system =
    ActorSystem::with_setup("CallingPerThreadReentrantClassify", Arc::new(ChannelBoundary::new()), setup);

  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system.actor_of(
    Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) })
      .with_dispatcher(CALLING_ID)
      .with_mailbox(PRIORITY_MAILBOX),
  );
  system.run_until_idle();

  let no_sender = system.dead_letters();
  *target.lock().unwrap() = Some((actor.clone(), no_sender.clone()));

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  assert!(mailbox.suspend(), "suspend actor");

  let actor_other = actor.clone();
  let sender_other = no_sender;
  thread::spawn(move || actor_other.tell("from-other", sender_other)).join().unwrap();

  trigger_on_resume.store(true, Ordering::SeqCst);
  assert!(mailbox.resume(), "resume actor");
  assert!(Mailbox::schedule(mailbox).is_none());

  let seen = handled.lock().unwrap().clone();
  assert!(seen.contains(&"from-other"), "gathered message must be delivered: {seen:?}");
  assert!(seen.contains(&"reentrant-from-classify"), "reentrant classify message must be delivered: {seen:?}");
  assert_eq!(seen.len(), 2, "expected exactly 2 delivered messages: {seen:?}");
}

/// With a bounded queue that spilled gathered messages into overflow, an
/// intervening self-send after dequeuing the first message must not leapfrog
/// older gathered overflow entries.
#[test]
fn gather_overflow_preserves_fifo_order_across_intervening_self_send() {
  let system = calling_system("CallingPerThreadOverflowFifo");
  let sender = system.dead_letters();
  let current_key = AllocArc::new(AtomicUsize::new(1));
  let key_fn_ref = AllocArc::clone(&current_key);
  let locks = SpinLockFactory;

  // Capacity 1: A in own, B gathered into overflow. Dequeue A, self-send C:
  // B spills into own first, C is refused (capacity 1), and next dequeue yields B.
  let make_cap1 = || -> Arc<dyn MessageQueue> {
    Arc::from(Box::new(BoundedQueue::new(1, &SpinLockFactory)) as Box<dyn MessageQueue>)
  };
  let cap1 = CallingThreadQueue::with_initial(
    make_cap1(),
    Box::new(make_cap1),
    Arc::from(Box::new(move || key_fn_ref.load(Ordering::Relaxed)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &locks,
  );
  current_key.store(1, Ordering::Relaxed);
  assert!(cap1.enqueue(Envelope::new(sender.clone(), Message::new("A"), sender.clone())).is_ok());
  current_key.store(2, Ordering::Relaxed);
  assert!(cap1.enqueue(Envelope::new(sender.clone(), Message::new("B"), sender.clone())).is_ok());
  current_key.store(1, Ordering::Relaxed);
  cap1.gather_other_threads();

  let first = cap1.dequeue().expect("dequeue A");
  assert_eq!(*first.message().downcast_ref::<&'static str>().unwrap(), "A");
  assert!(
    cap1.enqueue(Envelope::new(sender.clone(), Message::new("C"), sender.clone())).is_err(),
    "C must not leapfrog older overflow B when capacity is 1"
  );
  let second = cap1.dequeue().expect("dequeue B before any later self-send");
  assert_eq!(*second.message().downcast_ref::<&'static str>().unwrap(), "B");
  assert!(!cap1.has_messages());

  // Capacity 2: A, B in own; C gathered into overflow. Dequeue A and B, then
  // self-send D: C spills into own ahead of D, preserving A, B, C, D order.
  let key_fn_ref2 = AllocArc::clone(&current_key);
  let make_cap2 = || -> Arc<dyn MessageQueue> {
    Arc::from(Box::new(BoundedQueue::new(2, &SpinLockFactory)) as Box<dyn MessageQueue>)
  };
  let cap2 = CallingThreadQueue::with_initial(
    make_cap2(),
    Box::new(make_cap2),
    Arc::from(Box::new(move || key_fn_ref2.load(Ordering::Relaxed)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &locks,
  );
  current_key.store(1, Ordering::Relaxed);
  assert!(cap2.enqueue(Envelope::new(sender.clone(), Message::new("A"), sender.clone())).is_ok());
  assert!(cap2.enqueue(Envelope::new(sender.clone(), Message::new("B"), sender.clone())).is_ok());
  current_key.store(2, Ordering::Relaxed);
  assert!(cap2.enqueue(Envelope::new(sender.clone(), Message::new("C"), sender.clone())).is_ok());
  current_key.store(1, Ordering::Relaxed);
  cap2.gather_other_threads();

  assert_eq!(*cap2.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "A");
  assert_eq!(*cap2.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "B");
  assert!(cap2.enqueue(Envelope::new(sender.clone(), Message::new("D"), sender)).is_ok());
  assert_eq!(*cap2.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "C");
  assert_eq!(*cap2.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "D");
  assert!(!cap2.has_messages());
}

/// With a capacity-1 queue holding `A` in `own` and `B` in destination
/// overflow, consuming `A` and gathering a newly sent `C` from the same sender
/// must preserve FIFO order (`B` before `C`) instead of bypassing overflow into
/// the emptied `own` queue (`CallingThreadDispatcher.scala:109-123`, #2894).
#[test]
fn gather_other_threads_preserves_existing_overflow_order_across_re_gather() {
  let system = calling_system("CallingPerThreadReGatherOverflowFifo");
  let sender = system.dead_letters();
  let current_key = AllocArc::new(AtomicUsize::new(1));
  let key_fn_ref = AllocArc::clone(&current_key);
  let locks = SpinLockFactory;
  let make_cap1 = || -> Arc<dyn MessageQueue> {
    Arc::from(Box::new(BoundedQueue::new(1, &SpinLockFactory)) as Box<dyn MessageQueue>)
  };
  let queue = CallingThreadQueue::with_initial(
    make_cap1(),
    Box::new(make_cap1),
    Arc::from(Box::new(move || key_fn_ref.load(Ordering::Relaxed)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &locks,
  );

  // Fill context 1's capacity-1 queue with A, enqueue B on context 2, and gather -> B lands in overflow.
  current_key.store(1, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("A"), sender.clone())).is_ok());
  current_key.store(2, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("B"), sender.clone())).is_ok());
  current_key.store(1, Ordering::Relaxed);
  queue.gather_other_threads();

  // Consume A so own is empty while overflow still holds B, then sender enqueues C and context 1 gathers again.
  let first = queue.dequeue().expect("dequeue A");
  assert_eq!(*first.message().downcast_ref::<&'static str>().unwrap(), "A");
  current_key.store(2, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("C"), sender.clone())).is_ok());
  current_key.store(1, Ordering::Relaxed);
  queue.gather_other_threads();

  assert_eq!(queue.number_of_messages(), 2);
  let second = queue.dequeue().expect("dequeue B before C");
  let third = queue.dequeue().expect("dequeue C after B");
  assert_eq!(*second.message().downcast_ref::<&'static str>().unwrap(), "B");
  assert_eq!(*third.message().downcast_ref::<&'static str>().unwrap(), "C");
  assert!(!queue.has_messages());

  // Also verify FIFO order when own stays full during re-gather: A in own, B in overflow, C gathered -> A, B, C.
  current_key.store(1, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("A2"), sender.clone())).is_ok());
  current_key.store(2, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("B2"), sender.clone())).is_ok());
  current_key.store(1, Ordering::Relaxed);
  queue.gather_other_threads();
  current_key.store(2, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("C2"), sender)).is_ok());
  current_key.store(1, Ordering::Relaxed);
  queue.gather_other_threads();

  assert_eq!(*queue.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "A2");
  assert_eq!(*queue.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "B2");
  assert_eq!(*queue.dequeue().unwrap().message().downcast_ref::<&'static str>().unwrap(), "C2");
  assert!(!queue.has_messages());
}

/// Gathered envelopes stored in overflow must retain their `ClassifiedEnvelope`
/// so spilling them into a bounded queue uses `enqueue_classified` without
/// invoking `classify` a second time (#2890).
#[test]
fn gather_overflow_spill_classifies_each_gathered_envelope_only_once() {
  struct CountingClassifyQueue {
    inner: BoundedQueue,
    classify_calls: AllocArc<StdMutex<Vec<&'static str>>>,
    enqueued_priorities: AllocArc<StdMutex<Vec<(&'static str, MessagePriority)>>>,
  }

  impl MessageQueue for CountingClassifyQueue {
    fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
      let label = *envelope.message().downcast_ref::<&'static str>().expect("str label");
      self.classify_calls.lock().unwrap().push(label);
      let priority = match label {
        | "B" => MessagePriority::new(7),
        | _ => MessagePriority::new(1),
      };
      ClassifiedEnvelope::new(envelope, priority)
    }

    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
      let priority = envelope.priority();
      let raw = envelope.into_envelope();
      let label = *raw.message().downcast_ref::<&'static str>().expect("str label");
      let res = self.inner.enqueue_classified(ClassifiedEnvelope::new(raw, priority));
      if res.is_ok() {
        self.enqueued_priorities.lock().unwrap().push((label, priority));
      }
      res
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
  }

  let system = calling_system("CallingPerThreadOverflowClassifyOnce");
  let sender = system.dead_letters();
  let current_key = AllocArc::new(AtomicUsize::new(1));
  let key_fn_ref = AllocArc::clone(&current_key);
  let locks = SpinLockFactory;

  let own_classify_calls = AllocArc::new(StdMutex::new(Vec::new()));
  let own_enqueued_priorities = AllocArc::new(StdMutex::new(Vec::new()));
  let initial: Arc<dyn MessageQueue> = Arc::from(Box::new(CountingClassifyQueue {
    inner: BoundedQueue::new(1, &SpinLockFactory),
    classify_calls: AllocArc::clone(&own_classify_calls),
    enqueued_priorities: AllocArc::clone(&own_enqueued_priorities),
  }) as Box<dyn MessageQueue>);
  let make_other = || -> Arc<dyn MessageQueue> {
    Arc::from(Box::new(BoundedQueue::new(1, &SpinLockFactory)) as Box<dyn MessageQueue>)
  };
  let queue = CallingThreadQueue::with_initial(
    initial,
    Box::new(make_other),
    Arc::from(Box::new(move || key_fn_ref.load(Ordering::Relaxed)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &locks,
  );

  // Fill own (capacity 1) with A, enqueue B on context 2, then gather -> B is classified once for own and overflows.
  current_key.store(1, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("A"), sender.clone())).is_ok());
  current_key.store(2, Ordering::Relaxed);
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new("B"), sender.clone())).is_ok());
  current_key.store(1, Ordering::Relaxed);
  queue.gather_other_threads();

  assert_eq!(*own_classify_calls.lock().unwrap(), alloc::vec!["A", "B"]);

  // Dequeue A so own has room, then enqueue C to trigger spill_overflow_into for B.
  let first = queue.dequeue().expect("dequeue A");
  assert_eq!(*first.message().downcast_ref::<&'static str>().unwrap(), "A");
  assert!(
    queue.enqueue(Envelope::new(sender.clone(), Message::new("C"), sender)).is_err(),
    "C is refused because B spills into the capacity-1 own queue"
  );

  // B must NOT be classified a second time during spill; only A, B, C were classified once each.
  assert_eq!(*own_classify_calls.lock().unwrap(), alloc::vec!["A", "B", "C"]);
  assert_eq!(
    *own_enqueued_priorities.lock().unwrap(),
    alloc::vec![("A", MessagePriority::new(1)), ("B", MessagePriority::new(7))],
    "spilled envelope must preserve its original ClassifiedEnvelope priority"
  );

  let second = queue.dequeue().expect("dequeue spilled B");
  assert_eq!(*second.message().downcast_ref::<&'static str>().unwrap(), "B");
  assert!(!queue.has_messages());
}

/// The contexts of a queue under test: the calling one, those that have ended, and
/// how often the queue asked whether one is live.
#[derive(Default)]
struct Contexts {
  current: AtomicUsize,
  departed: StdMutex<BTreeSet<usize>>,
  asked: AtomicUsize,
}

impl Contexts {
  fn switch_to(&self, context: usize) {
    self.current.store(context, Ordering::SeqCst);
  }

  fn end(&self, context: usize) {
    self.departed.lock().unwrap().insert(context);
  }
}

/// A calling-thread queue over `make`, made by context 0, with its contexts.
fn queue_of_contexts(
  make: impl Fn() -> Arc<dyn MessageQueue> + Send + Sync + 'static,
) -> (CallingThreadQueue, AllocArc<Contexts>) {
  let contexts = AllocArc::new(Contexts::default());
  let (calling, asked) = (AllocArc::clone(&contexts), AllocArc::clone(&contexts));
  let queue = CallingThreadQueue::with_initial(
    make(),
    Box::new(make),
    Arc::from(Box::new(move || calling.current.load(Ordering::SeqCst)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(move |context| {
      asked.asked.fetch_add(1, Ordering::SeqCst);
      Some(!asked.departed.lock().unwrap().contains(&context))
    }),
    &SpinLockFactory,
  );
  (queue, contexts)
}

fn unbounded_queue() -> Arc<dyn MessageQueue> {
  Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>)
}

fn registered_contexts(queue: &CallingThreadQueue) -> Vec<usize> {
  queue.queues.all().into_iter().map(|(context, _)| context).collect()
}

fn send_number(queue: &CallingThreadQueue, sender: &ActorRef, number: usize) {
  assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new(number), sender.clone())).is_ok());
}

fn take_numbers(queue: &CallingThreadQueue) -> Vec<usize> {
  iter::from_fn(|| queue.dequeue())
    .map(|envelope| *envelope.message().downcast_ref::<usize>().expect("message number"))
    .collect()
}

/// Many sending contexts that come, have their message handled and go leave no
/// more than a fixed number of queues behind
/// (`CallingThreadDispatcher.scala:83-106`, #2882).
#[test]
fn drained_queues_of_departed_contexts_do_not_pile_up() {
  let sender = calling_system("CallingPerThreadReclaimDrained").dead_letters();
  let (queue, contexts) = queue_of_contexts(unbounded_queue);

  let mut most = 0;
  for context in 1..=1_000 {
    contexts.switch_to(context);
    send_number(&queue, &sender, context);
    assert_eq!(take_numbers(&queue), alloc::vec![context]);
    contexts.end(context);
    most = most.max(registered_contexts(&queue).len());
  }

  assert!(most < CallingThreadQueueVisits::SWEEP_FROM, "{most} queues registered for one live sender at a time");
  assert!(!queue.has_messages());
  assert!(queue.drain().is_empty());
  assert_eq!(registered_contexts(&queue), [0], "only the queue of the live context stays");
}

/// Two queues short of a power of two, a sweep brings the number of queues back below
/// it for the next short-lived sender. The new queues still pay for every sweep: the
/// questions to the host stay within two for each registration (#2882).
#[test]
fn short_lived_senders_beside_many_live_contexts_do_not_sweep_each_time() {
  const SHORT_LIVED: usize = 400;
  let sender = calling_system("CallingPerThreadReclaimBudget").dead_letters();
  for live in [14, 30, 62, 126] {
    let (queue, contexts) = queue_of_contexts(unbounded_queue);
    let send_from = |context| {
      contexts.switch_to(context);
      send_number(&queue, &sender, context);
      assert_eq!(take_numbers(&queue), alloc::vec![context]);
    };
    (1..live).for_each(send_from);
    let mut most = 0;
    for context in live..live + SHORT_LIVED {
      send_from(context);
      contexts.end(context);
      most = most.max(registered_contexts(&queue).len());
    }

    let asked = contexts.asked.load(Ordering::SeqCst);
    let registrations = live + SHORT_LIVED - 1;
    assert!(asked <= 2 * registrations, "{asked} questions for {registrations} registrations beside {live}");
    assert!(asked > 0 && most <= 2 * (live + 1), "{most} queues beside {live} live contexts");
  }
}

/// A live context keeps its queue through a gather, a drain and the sweeps of new
/// contexts, as a live thread keeps its `ThreadLocal`, and its queue is made once
/// (`CallingThreadDispatcher.scala:80-92`, `:356-368`). Those of departed contexts
/// go at the same moment.
#[test]
fn a_live_context_keeps_its_queue_while_departed_ones_go() {
  let sender = calling_system("CallingPerThreadReclaimLive").dead_letters();
  let made = AllocArc::new(AtomicUsize::new(0));
  let made_by_factory = AllocArc::clone(&made);
  let (queue, contexts) = queue_of_contexts(move || {
    made_by_factory.fetch_add(1, Ordering::SeqCst);
    unbounded_queue()
  });
  let send_from = |context| {
    contexts.switch_to(context);
    send_number(&queue, &sender, context);
  };
  for context in 1..=4 {
    send_from(context);
  }
  let queue_of = |context| queue.queues.get(context).map(|own| Arc::as_ptr(&own).cast::<()>());
  let live = [0, 1, 2].map(queue_of);
  contexts.end(3);
  contexts.end(4);

  contexts.switch_to(0);
  queue.gather_other_threads();
  assert_eq!(registered_contexts(&queue), [0, 1, 2], "a resume takes the departed contexts away, no other");
  assert_eq!(take_numbers(&queue), [1, 2, 3, 4]);

  assert!(queue.drain().is_empty());
  for context in 5..100 {
    send_from(context);
    contexts.end(context);
  }
  assert_eq!([0, 1, 2].map(queue_of), live);
  assert_eq!(made.load(Ordering::SeqCst), 5 + 95, "no live context got a second queue");
}

/// A host that cannot tell which contexts have departed keeps every queue: its
/// contexts are a fixed set.
#[test]
fn a_host_that_tracks_no_departure_keeps_every_queue() {
  let sender = calling_system("CallingPerThreadReclaimUnknown").dead_letters();
  let current = AllocArc::new(AtomicUsize::new(0));
  let calling = AllocArc::clone(&current);
  let queue = CallingThreadQueue::with_initial(
    unbounded_queue(),
    Box::new(unbounded_queue),
    Arc::from(Box::new(move || calling.load(Ordering::SeqCst)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &SpinLockFactory,
  );
  for context in 1..40 {
    current.store(context, Ordering::SeqCst);
    send_number(&queue, &sender, context);
  }

  queue.gather_other_threads();
  assert_eq!(queue.drain().len(), 39);

  assert_eq!(registered_contexts(&queue), (0..40).collect::<Vec<_>>());
}

/// Two holders of one context's queue are two visits: the first to leave does not
/// give the queue up for the other. A gather holds its queue while `classify` may
/// send again from the same context.
#[test]
fn a_queue_stays_until_its_last_visitor_has_left() {
  let sender = calling_system("CallingPerThreadReclaimVisitors").dead_letters();
  let (queue, contexts) = queue_of_contexts(unbounded_queue);
  contexts.switch_to(1);
  let outer = queue.own_queue();
  let inner = queue.own_queue();
  contexts.end(1);

  drop(inner);
  queue.reclaim_departed();
  assert_eq!(registered_contexts(&queue), [0, 1], "the outer visitor still holds the queue");
  assert!(outer.enqueue(Envelope::new(sender.clone(), Message::new(7_usize), sender)).is_ok());
  drop(outer);

  contexts.switch_to(0);
  queue.gather_other_threads();
  assert_eq!(take_numbers(&queue), [7]);
  assert_eq!(registered_contexts(&queue), [0]);
}

/// Departed contexts whose messages still wait keep their queues through every
/// sweep. A gather then delivers the messages in the order of each context, and
/// takes the emptied queues away (`CallingThreadDispatcher.scala:117-133`).
#[test]
fn pending_messages_of_departed_contexts_survive_until_a_gather() {
  let sender = calling_system("CallingPerThreadReclaimPending").dead_letters();
  let (queue, contexts) = queue_of_contexts(unbounded_queue);

  for context in 1..=100 {
    contexts.switch_to(context);
    send_number(&queue, &sender, 2 * context);
    send_number(&queue, &sender, 2 * context + 1);
    contexts.end(context);
  }
  assert_eq!(queue.number_of_messages(), 200);

  contexts.switch_to(0);
  queue.gather_other_threads();

  assert_eq!(registered_contexts(&queue), [0], "only the gathering context keeps a queue");
  assert_eq!(take_numbers(&queue), (2..202).collect::<Vec<usize>>());
  assert!(!queue.has_messages());
}

/// A close hands back what departed contexts left (`CallingThreadDispatcher.scala:381-394`).
#[test]
fn a_close_drains_departed_contexts_and_forgets_their_queues() {
  let sender = calling_system("CallingPerThreadReclaimClose").dead_letters();
  let (queue, contexts) = queue_of_contexts(unbounded_queue);
  for context in 1..=40 {
    contexts.switch_to(context);
    send_number(&queue, &sender, context);
    contexts.end(context);
  }

  assert_eq!(queue.drain().len(), 40);
  assert_eq!(registered_contexts(&queue), [0]);

  // A sender that was late for the close still finds a queue, and its message
  // reaches the next drain.
  send_number(&queue, &sender, 41);
  assert_eq!(queue.drain().len(), 1);
  assert_eq!(registered_contexts(&queue), [0]);
}

/// Overflow has no queue of its own, so an emptied queue stays registered while
/// overflow of its context waits: a gather finds overflow by the queues.
#[test]
fn an_empty_queue_with_waiting_overflow_stays_registered() {
  let sender = calling_system("CallingPerThreadReclaimOverflow").dead_letters();
  let (queue, contexts) =
    queue_of_contexts(|| Arc::from(Box::new(BoundedQueue::new(1, &SpinLockFactory)) as Box<dyn MessageQueue>));
  for context in [1, 2] {
    contexts.switch_to(context);
    send_number(&queue, &sender, context);
  }
  queue.gather_other_threads();
  assert_eq!(queue.dequeue().map(|envelope| *envelope.message().downcast_ref::<usize>().unwrap()), Some(2));
  contexts.end(2);

  queue.reclaim_departed();
  contexts.switch_to(0);
  queue.gather_other_threads();

  assert_eq!(take_numbers(&queue), [1]);
}

/// Messages of many threads that ended while the actor was suspended arrive when
/// it resumes, on the resuming thread (`CallingThreadDispatcher.scala:209-221`).
#[test]
fn resume_delivers_the_messages_of_many_departed_threads() {
  struct Recorder {
    handled: AllocArc<StdMutex<Vec<(usize, ThreadId)>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let number = *message.downcast_ref::<usize>().expect("message number");
      self.handled.lock().unwrap().push((number, thread::current().id()));
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadReclaimResume");
  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system
    .actor_of(Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) }).with_dispatcher(CALLING_ID));
  system.run_until_idle();
  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  assert!(mailbox.suspend(), "suspend actor");

  for number in 0..40_usize {
    let (actor, no_sender) = (actor.clone(), system.dead_letters());
    thread::spawn(move || actor.tell(number, no_sender)).join().unwrap();
  }
  assert_eq!(mailbox.number_of_messages(), 40);
  assert!(mailbox.resume(), "resume actor");
  assert!(Mailbox::schedule(mailbox).is_none());

  let resumed_on = thread::current().id();
  let mut handled = handled.lock().unwrap().clone();
  handled.sort_by_key(|&(number, _)| number);
  assert_eq!(handled, (0..40).map(|number| (number, resumed_on)).collect::<Vec<_>>());
}

/// A queue whose destination context orders by `priority` while every sending
/// context has a capacity-1 FIFO queue. Context 2 holds `fill` in its queue and
/// `low`, `high` in its overflow, and context 1 is the calling one.
fn queue_with_foreign_overflow(
  system: &ActorSystem,
  priority: impl Fn(&Message) -> MessagePriority + Send + Sync + 'static,
) -> CallingThreadQueue {
  let sender = system.dead_letters();
  let current_key = AllocArc::new(AtomicUsize::new(1));
  let key_fn_ref = AllocArc::clone(&current_key);
  let initial: Arc<dyn MessageQueue> =
    Arc::from(Box::new(PriorityQueue::new(priority, true, &SpinLockFactory)) as Box<dyn MessageQueue>);
  let make_sender_queue = || -> Arc<dyn MessageQueue> {
    Arc::from(Box::new(BoundedQueue::new(1, &SpinLockFactory)) as Box<dyn MessageQueue>)
  };
  let queue = CallingThreadQueue::with_initial(
    initial,
    Box::new(make_sender_queue),
    Arc::from(Box::new(move || key_fn_ref.load(Ordering::Relaxed)) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| Some(true)),
    &SpinLockFactory,
  );
  for (context, label) in [(2, "fill"), (3, "low"), (4, "high")] {
    current_key.store(context, Ordering::Relaxed);
    assert!(queue.enqueue(Envelope::new(sender.clone(), Message::new(label), sender.clone())).is_ok());
  }
  current_key.store(2, Ordering::Relaxed);
  queue.gather_other_threads();
  assert_eq!(queue.overflow.with(|map| map.get(&2).map(|own| own.len())), Some(2));
  current_key.store(1, Ordering::Relaxed);
  queue
}

fn label_priority(message: &Message) -> MessagePriority {
  MessagePriority::new(match *message.downcast_ref::<&'static str>().expect("str label") {
    | "high" => 0,
    | "fill" => 1,
    | _ => 2,
  })
}

fn dequeue_labels(queue: &CallingThreadQueue) -> Vec<&'static str> {
  iter::from_fn(|| queue.dequeue())
    .map(|envelope| *envelope.message().downcast_ref::<&'static str>().expect("str label"))
    .collect()
}

/// Overflow taken over from another context carries the priority that context's
/// queue gave it, so the destination queue must classify it again.
#[test]
fn gather_reclassifies_overflow_of_another_context_for_the_destination_queue() {
  let system = calling_system("CallingPerThreadForeignOverflowPriority");
  let queue = queue_with_foreign_overflow(&system, label_priority);

  queue.gather_other_threads();

  assert_eq!(dequeue_labels(&queue), alloc::vec!["high", "fill", "low"]);
  assert!(!queue.has_messages());
}

/// A `classify` that unwinds while overflow is gathered loses only the message
/// it was given: the rest stays queued for the next gather.
#[test]
fn unwinding_classify_during_overflow_gather_keeps_the_remaining_overflow() {
  let system = calling_system("CallingPerThreadForeignOverflowUnwind");
  let queue = queue_with_foreign_overflow(&system, |message| {
    assert_ne!(*message.downcast_ref::<&'static str>().expect("str label"), "low", "classify refuses low");
    label_priority(message)
  });

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| queue.gather_other_threads()));
  assert!(unwound.is_err(), "classify of low must unwind out of the gather");
  assert_eq!(queue.number_of_messages(), 2, "fill and high must stay queued");

  queue.gather_other_threads();
  assert_eq!(dequeue_labels(&queue), alloc::vec!["high", "fill"]);
}

/// The overflow of a context belongs behind its own queue: a gather must not put
/// a third context's envelope between the two.
#[test]
fn gather_takes_the_queue_and_the_overflow_of_a_context_as_one_line() {
  let system = calling_system("CallingPerThreadWholeLines");
  let queue = queue_with_foreign_overflow(&system, |_| MessagePriority::new(0));
  let sender = system.dead_letters();
  assert!(queue
    .queues
    .get(3)
    .expect("queue of context 3")
    .enqueue(Envelope::new(sender.clone(), Message::new("other-context"), sender))
    .is_ok());

  queue.gather_other_threads();

  assert_eq!(dequeue_labels(&queue), alloc::vec!["fill", "low", "high", "other-context"]);
}

/// If a custom queue factory reenters the same actor while creating a sending
/// thread's first queue, the superseded queue must be dropped outside the
/// `ContextQueues` lock so its `Drop` can query or send to the
/// mailbox without deadlocking.
#[test]
fn reentrant_queue_factory_drops_superseded_queue_outside_registry_lock() {
  struct ReentrantDropQueue {
    inner: Arc<dyn MessageQueue>,
    on_drop_target: Option<(ActorRef, ActorRef)>,
    dropped: AllocArc<AtomicBool>,
  }

  impl Drop for ReentrantDropQueue {
    fn drop(&mut self) {
      if let Some((actor, sender)) = self.on_drop_target.take() {
        let _ = actor.mailbox_endpoint().expect("mailbox").has_messages();
        actor.tell("from-superseded-drop", sender);
        self.dropped.store(true, Ordering::SeqCst);
      }
    }
  }

  impl MessageQueue for ReentrantDropQueue {
    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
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
  }

  struct ReentrantFactory {
    target: AllocArc<StdMutex<Option<(ActorRef, ActorRef)>>>,
    trigger: AllocArc<AtomicBool>,
    superseded_dropped: AllocArc<AtomicBool>,
  }

  impl MessageQueueFactory for ReentrantFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      let inner: Arc<dyn MessageQueue> = Arc::from(Box::new(UnboundedQueue::new(locks)) as Box<dyn MessageQueue>);
      if self.trigger.swap(false, Ordering::SeqCst) {
        let pair = self.target.lock().unwrap().clone();
        if let Some((actor, sender)) = pair.clone() {
          // Reentrantly populates this thread's registry entry before outer factory returns.
          actor.tell("from-nested-factory", sender);
        }
        return Arc::from(Box::new(ReentrantDropQueue {
          inner,
          on_drop_target: pair,
          dropped: AllocArc::clone(&self.superseded_dropped),
        }) as Box<dyn MessageQueue>);
      }
      inner
    }
  }

  struct Recorder {
    handled: AllocArc<StdMutex<Vec<&'static str>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push(label);
      Ok(())
    }
  }

  const FACTORY_MAILBOX: &str = "reentrant-factory-mailbox";
  let target = AllocArc::new(StdMutex::new(None));
  let trigger = AllocArc::new(AtomicBool::new(false));
  let superseded_dropped = AllocArc::new(AtomicBool::new(false));
  let factory = Arc::new(ReentrantFactory {
    target: AllocArc::clone(&target),
    trigger: AllocArc::clone(&trigger),
    superseded_dropped: AllocArc::clone(&superseded_dropped),
  });
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let mut mailboxes = DispatchSettings::default();
  mailboxes.set_mailbox_kind(FACTORY_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system = ActorSystem::with_setup("CallingPerThreadFactoryDrop", Arc::new(ChannelBoundary::new()), setup);

  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system.actor_of(
    Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) })
      .with_dispatcher(CALLING_ID)
      .with_mailbox(FACTORY_MAILBOX),
  );
  system.run_until_idle();

  let no_sender = system.dead_letters();
  *target.lock().unwrap() = Some((actor.clone(), no_sender.clone()));
  trigger.store(true, Ordering::SeqCst);

  // Send from a fresh thread so `own_queue` invokes `ReentrantFactory::create_queue`.
  thread::spawn(move || actor.tell("from-outer", no_sender)).join().unwrap();

  assert!(superseded_dropped.load(Ordering::SeqCst), "superseded queue must have been dropped");
  let seen = handled.lock().unwrap().clone();
  assert!(seen.contains(&"from-nested-factory"), "nested factory send must be delivered: {seen:?}");
  assert!(seen.contains(&"from-superseded-drop"), "drop send must be delivered: {seen:?}");
  assert!(seen.contains(&"from-outer"), "outer send must be delivered: {seen:?}");
}

/// A live send arriving while `resume` is gathering suspended queues must wait
/// for the gather + suspension transition to complete, and then execute on its
/// own sending thread rather than being stolen by the resuming thread's gather
/// (`CallingThreadDispatcher.scala:209-218`, `:232-243`).
#[test]
fn live_send_during_resume_gather_executes_on_sending_thread_not_resuming_thread() {
  struct GatherHookFactory {
    trigger: AllocArc<AtomicBool>,
    gather_started: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
  }

  impl MessageQueueFactory for GatherHookFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      let trigger = AllocArc::clone(&self.trigger);
      let gather_started = AllocArc::clone(&self.gather_started);
      Arc::from(Box::new(PriorityQueue::new(
        move |message| {
          if let Some(&label) = message.downcast_ref::<&'static str>() {
            if label == "while-suspended" && trigger.swap(false, Ordering::SeqCst) {
              if let Some(tx) = gather_started.lock().unwrap().take() {
                let _ = tx.send(());
              }
              thread::sleep(dilated(Duration::from_millis(30)));
            }
          }
          MessagePriority::new(0)
        },
        false,
        locks,
      )) as Box<dyn MessageQueue>)
    }
  }

  struct Recorder {
    handled: AllocArc<StdMutex<Vec<(&'static str, ThreadId)>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push((label, thread::current().id()));
      Ok(())
    }
  }

  const GATHER_MAILBOX: &str = "gather-hook-mailbox";
  let trigger = AllocArc::new(AtomicBool::new(false));
  let (gather_tx, gather_rx) = mpsc::channel();
  let gather_started = AllocArc::new(StdMutex::new(Some(gather_tx)));
  let factory = Arc::new(GatherHookFactory { trigger: AllocArc::clone(&trigger), gather_started });
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let mut mailboxes = DispatchSettings::default();
  mailboxes.set_mailbox_kind(GATHER_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system =
    ActorSystem::with_setup("CallingPerThreadLiveSendDuringGather", Arc::new(ChannelBoundary::new()), setup);

  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system.actor_of(
    Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) })
      .with_dispatcher(CALLING_ID)
      .with_mailbox(GATHER_MAILBOX),
  );
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let no_sender = system.dead_letters();
  assert!(mailbox.suspend(), "suspend actor");

  let actor_a = actor.clone();
  let sender_a = no_sender.clone();
  thread::spawn(move || actor_a.tell("while-suspended", sender_a)).join().unwrap();

  let actor_b = actor.clone();
  let sender_b = no_sender;
  let live_sender = thread::spawn(move || {
    let tid = thread::current().id();
    gather_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("gather started");
    actor_b.tell("live-during-resume", sender_b);
    tid
  });

  let resume_tid = thread::current().id();
  trigger.store(true, Ordering::SeqCst);
  assert!(mailbox.resume(), "resume actor");
  assert!(Mailbox::schedule(mailbox).is_none());
  let live_tid = live_sender.join().unwrap();

  let seen = handled.lock().unwrap().clone();
  assert_ne!(resume_tid, live_tid);
  assert!(seen.contains(&("while-suspended", resume_tid)), "suspended message must run on resuming thread: {seen:?}");
  assert!(
    seen.contains(&("live-during-resume", live_tid)),
    "live send arriving during resume gather must execute on sending thread: {seen:?}"
  );
}

/// If a custom queue's `enqueue_classified()` reenters the same actor with
/// `tell()` while another thread starts `resume()`, the already-admitted
/// sender context must be allowed to reenter without deadlocking on
/// `resume_owner`.
#[test]
fn reentrant_enqueue_classified_during_concurrent_resume_does_not_deadlock() {
  struct ReentrantEnqueueQueue {
    inner: Arc<dyn MessageQueue>,
    target: AllocArc<StdMutex<Option<(ActorRef, ActorRef)>>>,
    trigger: AllocArc<AtomicBool>,
    entered_enqueue: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
  }

  impl MessageQueue for ReentrantEnqueueQueue {
    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
      let priority = envelope.priority();
      let raw = envelope.into_envelope();
      let is_outer = raw.message().downcast_ref::<&'static str>().is_some_and(|&label| label == "outer");
      if is_outer && self.trigger.swap(false, Ordering::SeqCst) {
        if let Some(tx) = self.entered_enqueue.lock().unwrap().take() {
          let _ = tx.send(());
        }
        // Give the resuming thread time to set `resume_owner` and wait on `calling_enqueues`.
        thread::sleep(dilated(Duration::from_millis(30)));
        if let Some((actor, sender)) = self.target.lock().unwrap().clone() {
          actor.tell("inner-reentrant", sender);
        }
      }
      self.inner.enqueue_classified(ClassifiedEnvelope::new(raw, priority))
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
  }

  struct ReentrantEnqueueFactory {
    target: AllocArc<StdMutex<Option<(ActorRef, ActorRef)>>>,
    trigger: AllocArc<AtomicBool>,
    entered_enqueue: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
  }

  impl MessageQueueFactory for ReentrantEnqueueFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      Arc::from(Box::new(ReentrantEnqueueQueue {
        inner: Arc::from(Box::new(UnboundedQueue::new(locks)) as Box<dyn MessageQueue>),
        target: AllocArc::clone(&self.target),
        trigger: AllocArc::clone(&self.trigger),
        entered_enqueue: AllocArc::clone(&self.entered_enqueue),
      }) as Box<dyn MessageQueue>)
    }
  }

  struct Recorder {
    handled: AllocArc<StdMutex<Vec<&'static str>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push(label);
      Ok(())
    }
  }

  const REENTRANT_MAILBOX: &str = "reentrant-enqueue-mailbox";
  let target = AllocArc::new(StdMutex::new(None));
  let trigger = AllocArc::new(AtomicBool::new(false));
  let (entered_tx, entered_rx) = mpsc::channel();
  let entered_enqueue = AllocArc::new(StdMutex::new(Some(entered_tx)));
  let factory = Arc::new(ReentrantEnqueueFactory {
    target: AllocArc::clone(&target),
    trigger: AllocArc::clone(&trigger),
    entered_enqueue,
  });
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let mut mailboxes = DispatchSettings::default();
  mailboxes.set_mailbox_kind(REENTRANT_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system = ActorSystem::with_setup("CallingPerThreadReentrantEnqueue", Arc::new(ChannelBoundary::new()), setup);

  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  let actor = system.actor_of(
    Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) })
      .with_dispatcher(CALLING_ID)
      .with_mailbox(REENTRANT_MAILBOX),
  );
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let no_sender = system.dead_letters();
  *target.lock().unwrap() = Some((actor.clone(), no_sender.clone()));
  assert!(mailbox.suspend(), "suspend actor");

  trigger.store(true, Ordering::SeqCst);
  let actor_s = actor.clone();
  let sender_s = no_sender;
  let sender_thread = thread::spawn(move || {
    actor_s.tell("outer", sender_s);
  });

  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("outer entered enqueue_classified");
  assert!(mailbox.resume(), "resume actor");
  assert!(Mailbox::schedule(mailbox).is_none());
  sender_thread.join().unwrap();

  let seen = handled.lock().unwrap().clone();
  assert!(seen.contains(&"outer"), "outer message must be delivered: {seen:?}");
  assert!(seen.contains(&"inner-reentrant"), "inner reentrant message must be delivered: {seen:?}");
  assert_eq!(seen.len(), 2, "expected both outer and inner messages: {seen:?}");
}

/// If a custom queue's `enqueue_classified()` sends a system message to its
/// actor while another thread processes `SystemMessage::Resume` (holding
/// `ctd_lock` and waiting for `calling_enqueues` to reach zero), the nested
/// system send must not synchronously wait for `ctd_lock` and deadlock.
#[test]
fn reentrant_system_send_from_enqueue_classified_during_resume_does_not_deadlock() {
  struct SystemSendEnqueueQueue {
    inner: Arc<dyn MessageQueue>,
    target: AllocArc<StdMutex<Option<ActorRef>>>,
    trigger: AllocArc<AtomicBool>,
    entered_enqueue: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
  }

  impl MessageQueue for SystemSendEnqueueQueue {
    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
      let priority = envelope.priority();
      let raw = envelope.into_envelope();
      let is_outer = raw.message().downcast_ref::<&'static str>().is_some_and(|&label| label == "outer");
      if is_outer && self.trigger.swap(false, Ordering::SeqCst) {
        if let Some(tx) = self.entered_enqueue.lock().unwrap().take() {
          let _ = tx.send(());
        }
        // Give the resuming thread time to acquire `ctd_lock`, enter `resume`,
        // install `resume_owner`, and wait on `calling_enqueues`.
        thread::sleep(dilated(Duration::from_millis(30)));
        if let Some(actor) = self.target.lock().unwrap().clone() {
          let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
          let _ = Mailbox::system_send(mailbox, SystemMessage::Terminate);
        }
      }
      self.inner.enqueue_classified(ClassifiedEnvelope::new(raw, priority))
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
  }

  struct SystemSendEnqueueFactory {
    target: AllocArc<StdMutex<Option<ActorRef>>>,
    trigger: AllocArc<AtomicBool>,
    entered_enqueue: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
  }

  impl MessageQueueFactory for SystemSendEnqueueFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      Arc::from(Box::new(SystemSendEnqueueQueue {
        inner: Arc::from(Box::new(UnboundedQueue::new(locks)) as Box<dyn MessageQueue>),
        target: AllocArc::clone(&self.target),
        trigger: AllocArc::clone(&self.trigger),
        entered_enqueue: AllocArc::clone(&self.entered_enqueue),
      }) as Box<dyn MessageQueue>)
    }
  }

  struct NoOp;
  impl Actor for NoOp {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  const SYS_MAILBOX: &str = "reentrant-sys-enqueue-mailbox";
  let target = AllocArc::new(StdMutex::new(None));
  let trigger = AllocArc::new(AtomicBool::new(false));
  let (entered_tx, entered_rx) = mpsc::channel();
  let entered_enqueue = AllocArc::new(StdMutex::new(Some(entered_tx)));
  let factory = Arc::new(SystemSendEnqueueFactory {
    target: AllocArc::clone(&target),
    trigger: AllocArc::clone(&trigger),
    entered_enqueue,
  });
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let mut mailboxes = DispatchSettings::default();
  mailboxes.set_mailbox_kind(SYS_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system = ActorSystem::with_setup("CallingPerThreadReentrantSysSend", Arc::new(ChannelBoundary::new()), setup);

  let actor = system.actor_of(Props::new(|| NoOp).with_dispatcher(CALLING_ID).with_mailbox(SYS_MAILBOX));
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let no_sender = system.dead_letters();
  *target.lock().unwrap() = Some(actor.clone());
  assert!(mailbox.suspend(), "suspend actor");

  trigger.store(true, Ordering::SeqCst);
  let actor_s = actor.clone();
  let sender_s = no_sender;
  let sender_thread = thread::spawn(move || {
    actor_s.tell("outer", sender_s);
  });

  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("outer entered enqueue_classified");
  assert!(Mailbox::system_send(mailbox, SystemMessage::Resume { cause: None }).is_ok());
  sender_thread.join().unwrap();
  assert!(mailbox.is_closed(), "reentrant Terminate system message must close the actor without deadlocking");
}

/// A message sent from another thread to a calling-thread actor before
/// `Mailbox::point()` marks it started must be gathered into the starting
/// thread's queue rather than remaining stranded in the sender's queue.
#[test]
fn point_gathers_messages_enqueued_from_other_thread_before_start() {
  struct Recorder {
    handled: AllocArc<StdMutex<Vec<&'static str>>>,
  }
  impl Actor for Recorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      let label = *message.downcast_ref::<&'static str>().expect("str label");
      self.handled.lock().unwrap().push(label);
      Ok(())
    }
  }

  let mut system = calling_system("CallingPerThreadPointGather");
  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let handled_actor = AllocArc::clone(&handled);
  // Do not call `run_until_idle()` yet: `/user` has not pointed the child actor.
  let actor = system
    .actor_of(Props::new(move || Recorder { handled: AllocArc::clone(&handled_actor) }).with_dispatcher(CALLING_ID));
  let no_sender = system.dead_letters();
  thread::spawn(move || actor.tell("before-start", no_sender)).join().unwrap();

  // Now `/user` runs on the main thread and points the calling-thread child.
  system.run_until_idle();

  assert_eq!(*handled.lock().unwrap(), alloc::vec!["before-start"]);
}

/// If `Resume` is already queued in `mailbox.system` while another thread is
/// inside `enqueue_classified` and triggers a nested `Mailbox::system_send`,
/// execution of the system run must be deferred until enqueue admission exits
/// so `Mailbox::resume` does not self-deadlock waiting on its own
/// `calling_enqueues` count.
#[test]
fn deferred_admitted_system_send_does_not_deadlock_with_queued_resume() {
  struct QueuedResumeEnqueueQueue {
    inner: Arc<dyn MessageQueue>,
    target: AllocArc<StdMutex<Option<ActorRef>>>,
    trigger: AllocArc<AtomicBool>,
    entered_enqueue: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
    resume_enqueued: AllocArc<StdMutex<Option<mpsc::Receiver<()>>>>,
  }

  impl MessageQueue for QueuedResumeEnqueueQueue {
    fn enqueue_classified(&self, classified: ClassifiedEnvelope) -> Result<(), Envelope> {
      let result = self.inner.enqueue_classified(classified);
      if self.trigger.swap(false, Ordering::SeqCst) {
        if let Some(tx) = self.entered_enqueue.lock().unwrap().take() {
          let _ = tx.send(());
        }
        if let Some(rx) = self.resume_enqueued.lock().unwrap().take() {
          rx.recv_timeout(dilated(Duration::from_secs(5))).expect("main thread enqueued Resume");
        }
        let target = self.target.lock().unwrap().clone();
        if let Some(actor) = target {
          let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
          let _ = Mailbox::system_send(mailbox, SystemMessage::Terminate);
        }
      }
      result
    }

    fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
      self.inner.enqueue(envelope)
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
  }

  struct QueuedResumeEnqueueFactory {
    target: AllocArc<StdMutex<Option<ActorRef>>>,
    trigger: AllocArc<AtomicBool>,
    entered_enqueue: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
    resume_enqueued: AllocArc<StdMutex<Option<mpsc::Receiver<()>>>>,
  }

  impl MessageQueueFactory for QueuedResumeEnqueueFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      Arc::from(Box::new(QueuedResumeEnqueueQueue {
        inner: Arc::from(Box::new(UnboundedQueue::new(locks)) as Box<dyn MessageQueue>),
        target: AllocArc::clone(&self.target),
        trigger: AllocArc::clone(&self.trigger),
        entered_enqueue: AllocArc::clone(&self.entered_enqueue),
        resume_enqueued: AllocArc::clone(&self.resume_enqueued),
      }) as Box<dyn MessageQueue>)
    }
  }

  struct NoOp;
  impl Actor for NoOp {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  const SYS_MAILBOX: &str = "deferred-sys-enqueue-mailbox";
  let target = AllocArc::new(StdMutex::new(None));
  let trigger = AllocArc::new(AtomicBool::new(false));
  let (entered_tx, entered_rx) = mpsc::channel();
  let (resume_tx, resume_rx) = mpsc::channel();
  let factory = Arc::new(QueuedResumeEnqueueFactory {
    target: AllocArc::clone(&target),
    trigger: AllocArc::clone(&trigger),
    entered_enqueue: AllocArc::new(StdMutex::new(Some(entered_tx))),
    resume_enqueued: AllocArc::new(StdMutex::new(Some(resume_rx))),
  });
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: String::from(CALLING_ID), kind: DispatcherKind::CallingThread });
  let mut mailboxes = DispatchSettings::default();
  mailboxes.set_mailbox_kind(SYS_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let setup = ActorSystemSetup::empty().with_setup(dispatchers).with_setup(mailboxes);
  let mut system = ActorSystem::with_setup("CallingPerThreadDeferredSysSend", Arc::new(ChannelBoundary::new()), setup);

  let actor = system.actor_of(Props::new(|| NoOp).with_dispatcher(CALLING_ID).with_mailbox(SYS_MAILBOX));
  system.run_until_idle();

  let mailbox = actor.mailbox_endpoint().expect("mailbox endpoint");
  let no_sender = system.dead_letters();
  *target.lock().unwrap() = Some(actor.clone());
  assert!(mailbox.suspend(), "suspend actor");

  trigger.store(true, Ordering::SeqCst);
  let actor_s = actor.clone();
  let sender_thread = thread::spawn(move || {
    actor_s.tell("outer", no_sender);
  });

  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("outer entered enqueue_classified");
  // Simulate T1 enqueueing Resume and pausing before reserving a run.
  assert!(mailbox.system_enqueue(SystemMessage::Resume { cause: None }).is_ok());
  resume_tx.send(()).expect("signal Resume enqueued");

  sender_thread.join().unwrap();
  assert!(mailbox.is_closed(), "deferred Terminate after queued Resume must close the actor without deadlocking");
}

/// Given `M1` sent before start and `M2` sent by the same thread during start
/// (while the starting thread is paused between gathering `M1` and running
/// `attach`), the actor must handle `M1` before `M2` in every interleaving
/// (`RepointableActorRef.scala:224-250`, `CallingThreadDispatcher.scala:183-191`,
/// `:279-306`, #2908).
#[test]
fn send_during_start_after_gather_preserves_sender_fifo_order() {
  use alloc::vec;

  use fraktor_actor_domain::actor::Address;
  use fraktor_actor_port::execution_context_id;

  use crate::kernel::{
    actor::{
      actor_path::{ActorPath, RootActorPath},
      actor_ref::next_actor_ref,
    },
    dispatch::{
      calling_thread::{CallingThreadRunner, ManualExecutor},
      mailbox::{MailboxCell, MailboxRun, Next, RunOutcome},
      RunLimits,
    },
    executor::FunctionBoundary,
  };

  struct HoldAfterGatherQueue {
    inner: CallingThreadQueue,
    gathered: AllocArc<StdMutex<Option<mpsc::Sender<()>>>>,
    sender_ready: AllocArc<StdMutex<Option<mpsc::Receiver<()>>>>,
  }

  impl MessageQueue for HoldAfterGatherQueue {
    fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
      self.inner.classify(envelope)
    }

    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
      self.inner.enqueue_classified(envelope)
    }

    fn dequeue(&self) -> Option<Envelope> {
      self.inner.dequeue()
    }

    fn has_messages(&self) -> bool {
      self.inner.has_messages()
    }

    fn has_own_messages(&self) -> bool {
      self.inner.has_own_messages()
    }

    fn gather_other_threads(&self) {
      self.inner.gather_other_threads();
      if let Some(tx) = self.gathered.lock().unwrap().take() {
        let _ = tx.send(());
      }
      if let Some(rx) = self.sender_ready.lock().unwrap().take() {
        rx.recv_timeout(dilated(Duration::from_secs(5))).expect("sender ready to send M2");
        // Hold the starting thread after take-over so a concurrent M2 can
        // race to overtake M1 if start does not serialize against sends.
        thread::sleep(dilated(Duration::from_millis(30)));
      }
    }

    fn calling_context_key(&self) -> usize {
      self.inner.calling_context_key()
    }

    fn is_calling_context_admitted(&self, context: usize) -> bool {
      self.inner.is_calling_context_admitted(context)
    }

    fn enter_calling_admission(&self, context: usize) {
      self.inner.enter_calling_admission(context);
    }

    fn leave_calling_admission(&self, context: usize) {
      self.inner.leave_calling_admission(context);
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

    fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
      self.inner.enqueue_first(envelopes)
    }
  }

  struct RecordingCell {
    handled: AllocArc<StdMutex<Vec<&'static str>>>,
  }

  impl MailboxCell for RecordingCell {
    type Env<'a> = ();

    fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
      let label = *envelope.message().downcast_ref::<&'static str>().expect("str message");
      self.handled.lock().unwrap().push(label);
      Next::Continue
    }

    fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
  }

  let handled = AllocArc::new(StdMutex::new(Vec::new()));
  let executor: Arc<ManualExecutor<RecordingCell>> = Arc::new(ManualExecutor::new(1, None, &SpinLockFactory));
  let ctx_key = Arc::new(|| execution_context_id().unwrap_or(0));
  let ctx_key_runner = Arc::clone(&ctx_key);
  executor.install_calling_thread(CallingThreadRunner::new(move |run: MailboxRun<RecordingCell>| {
    let mailbox = Arc::clone(run.mailbox());
    let key = (ctx_key_runner)();
    while !mailbox.ctd_lock.try_acquire(key) {
      mailbox.ctd_lock.wait_for_release(key);
    }
    let mut current = run;
    while let RunOutcome::Again(next) = current.run(&mut (), None).outcome {
      current = next;
    }
    mailbox.ctd_lock.release(key);
    None
  }));

  let (gathered_tx, gathered_rx) = mpsc::channel();
  let (sender_ready_tx, sender_ready_rx) = mpsc::channel();
  let make_unbounded =
    || -> Arc<dyn MessageQueue> { Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>) };
  let inner_queue = CallingThreadQueue::with_initial(
    make_unbounded(),
    Box::new(make_unbounded),
    Arc::from(Box::new(move || (ctx_key)()) as Box<dyn Fn() -> usize + Send + Sync>),
    Box::new(|_| None),
    &SpinLockFactory,
  );
  let queue: Arc<dyn MessageQueue> = Arc::new(HoldAfterGatherQueue {
    inner: inner_queue,
    gathered: AllocArc::new(StdMutex::new(Some(gathered_tx))),
    sender_ready: AllocArc::new(StdMutex::new(Some(sender_ready_rx))),
  });

  let limits = RunLimits::calling_thread();
  let mailbox = Arc::new(
    Mailbox::for_actor(queue, limits, Arc::downgrade(&executor), Arc::new(|_, _| {})).with_deferred_start(true),
  );
  mailbox.install_cell(RecordingCell { handled: AllocArc::clone(&handled) });

  let root = RootActorPath::new(Address::new("fraktor", "ctd-start-order"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));

  let (m1_sent_tx, m1_sent_rx) = mpsc::channel();
  let mailbox_t = Arc::clone(&mailbox);
  let actor_t = actor;
  let sender_thread = thread::spawn(move || {
    let m1 = Envelope::new(actor_t.clone(), Message::new("M1"), actor_t.clone());
    assert!(Mailbox::send(&mailbox_t, m1).is_ok());
    m1_sent_tx.send(()).unwrap();

    gathered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("starting thread gathered M1");
    sender_ready_tx.send(()).unwrap();

    let m2 = Envelope::new(actor_t.clone(), Message::new("M2"), actor_t);
    assert!(Mailbox::send(&mailbox_t, m2).is_ok());
  });

  m1_sent_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("thread T sent M1 before start");
  assert!(Mailbox::point_and_enqueue_create(&mailbox, |mailbox| assert!(Mailbox::schedule(mailbox).is_none())));
  sender_thread.join().unwrap();

  assert_eq!(*handled.lock().unwrap(), vec!["M1", "M2"], "M1 must be handled before M2 in every interleaving");
}
