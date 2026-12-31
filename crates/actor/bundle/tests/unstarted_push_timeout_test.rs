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

//! `pekko.actor.unstarted-push-timeout` bounds how long a thread waits that sends to a top-level actor
//! while the guardian moves what the actor was sent before its start into its mailbox
//! (`RepointableActorRef.scala:222, 267-290`).

use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::UnstartedPushTimeout;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const MAILBOX: &str = "stops-the-move";

type Numbers = Arc<Mutex<Vec<u32>>>;

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

/// Says that the move has reached the queue, and what it waits for then.
struct Gate {
  reached: mpsc::Sender<()>,
  released: mpsc::Receiver<()>,
  limit: Duration,
}

/// Makes a queue that stops at the first envelope the guardian moves into it.
struct StoppingType(Mutex<Option<Gate>>);

struct Stopping {
  gate: Mutex<Option<Gate>>,
  inner: UnboundedQueue,
}

impl MessageQueueFactory for StoppingType {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(Stopping { gate: Mutex::new(self.0.lock().unwrap().take()), inner: UnboundedQueue::new(locks) })
  }
}

impl MessageQueue for Stopping {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let gate = self.gate.lock().unwrap().take();
    if let Some(Gate { reached, released, limit }) = gate {
      reached.send(()).expect("the sender waits for the move");
      assert!(
        released.recv_timeout(limit).is_ok() || limit < dilated(1_000),
        "the sender returns before the move ends"
      );
    }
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
    true
  }
}

struct Recorder(Numbers);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().extend(message.downcast_ref::<u32>());
    Ok(())
  }
}

/// Sends 1 before the start of a top-level actor, and 2 from another thread while the guardian moves 1.
/// The move goes on once the other thread has returned, or after `limit`. Returns what the actor got
/// and what went to the dead letters.
fn sends_during_the_move(setting: Option<UnstartedPushTimeout>, limit: Duration) -> (Vec<u32>, Vec<u32>) {
  let (reached, at_the_queue) = mpsc::channel();
  let (returned, released) = mpsc::channel();
  let stopping = Arc::new(StoppingType(Mutex::new(Some(Gate { reached, released, limit }))));
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(MAILBOX, MailboxKind::Custom(stopping, MailboxSemantics::Unbounded));
  let mut setup = ActorSystemSetup::empty().with_setup(settings);
  if let Some(setting) = setting {
    setup = setup.with_setup(setting);
  }
  let mut system = ActorSystem::with_setup("UnstartedPushTimeout", Arc::new(ChannelBoundary::new()), setup);
  let (received, dead) = (Numbers::default(), Numbers::default());
  let listener = system.function_ref("dead-letters", {
    let dead = Arc::clone(&dead);
    move |_sender, message| {
      let letter = message.downcast_ref::<DeadLetter>();
      dead.lock().unwrap().extend(letter.and_then(|letter| letter.message().downcast_ref::<u32>()));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let actor = system.actor_of({
    let received = Arc::clone(&received);
    Props::new(move || Recorder(Arc::clone(&received))).with_mailbox(MAILBOX)
  });
  actor.tell(1_u32, system.dead_letters());
  let other = thread::spawn({
    let nobody = system.dead_letters();
    move || {
      at_the_queue.recv_timeout(dilated(5_000)).expect("the guardian moves the first message");
      actor.tell(2_u32, nobody);
      // The move no longer listens when it has gone on by itself.
      match returned.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
  });
  system.run_until_idle();
  other.join().expect("the other thread ends");
  system.run_until_idle();
  let numbers = |numbers: Numbers| numbers.lock().unwrap().clone();
  (numbers(received), numbers(dead))
}

#[test]
fn a_sender_gives_up_after_the_timeout_of_the_setup() {
  let setting = UnstartedPushTimeout::new(dilated(40));
  assert_eq!(sends_during_the_move(Some(setting), dilated(3_000)), (vec![1], vec![2]));
}

#[test]
fn a_sender_waits_for_the_move_until_then() {
  let setting = UnstartedPushTimeout::new(dilated(30_000));
  assert_eq!(sends_during_the_move(Some(setting), dilated(60)), (vec![1, 2], vec![]));
}

#[test]
fn a_sender_waits_for_the_move_without_a_setup() {
  assert_eq!(sends_during_the_move(None, dilated(60)), (vec![1, 2], vec![]));
}
