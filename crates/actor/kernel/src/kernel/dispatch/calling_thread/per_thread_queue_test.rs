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

mod per_thread_queue_mbt_test;

use alloc::{boxed::Box, string::String, sync::Arc as AllocArc, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{mpsc, Mutex as StdMutex};
use std::thread::{self, ThreadId};

use super::CallingThreadQueue;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::message_queue::{BoundedQueue, MessageQueue};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{dilated, ChannelBoundary};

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
  assert!(crate::kernel::dispatch::mailbox::Mailbox::schedule(&mailbox));

  let seen = handled.lock().unwrap().clone();
  assert_eq!(seen.len(), 2, "resume must handle messages from all senders: {seen:?}");
  assert!(
    seen.iter().all(|&(_, tid)| tid == resume_tid),
    "all gathered messages must run on resuming thread: {seen:?}"
  );
  assert!(seen.iter().any(|&(label, _)| label == "from-a"));
  assert!(seen.iter().any(|&(label, _)| label == "from-b"));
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
