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

use std::any::type_name;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::UnstartedPushTimeout;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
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

/// What the sender of a dropped message publishes ahead of the dead letter
/// (`RepointableActorRef.scala:283-288`).
const WARNING: &str = "dropping message of typeclass u32 due to lock timeout";

/// Sends 1 before the start of a top-level actor, and 2 from another thread while the guardian moves 1.
/// The move goes on once the other thread has returned, or after `limit`. Returns what the actor got
/// and, in their order, the texts of the warnings about a dropped message and the dead letters.
fn sends_during_the_move(
  setting: Option<UnstartedPushTimeout>,
  limit: Duration,
  dispatcher: Option<&str>,
) -> (Vec<u32>, Vec<String>) {
  sends_one_during_the_move(Message::new(2_u32), setting, limit, dispatcher)
}

/// The same with `second` in place of 2. A dead letter about a dead letter shows both.
fn sends_one_during_the_move(
  second: Message,
  setting: Option<UnstartedPushTimeout>,
  limit: Duration,
  dispatcher: Option<&str>,
) -> (Vec<u32>, Vec<String>) {
  let (reached, at_the_queue) = mpsc::channel();
  let (returned, released) = mpsc::channel();
  let stopping = Arc::new(StoppingType(Mutex::new(Some(Gate { reached, released, limit }))));
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(MAILBOX, MailboxKind::Custom(stopping, MailboxSemantics::Unbounded));
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let dispatchers = Dispatchers::with_defaults().with_config_if_absent(calling_thread);
  let mut setup = ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers);
  if let Some(setting) = setting {
    setup = setup.with_setup(setting);
  }
  let mut system = ActorSystem::with_setup("UnstartedPushTimeout", Arc::new(ChannelBoundary::new()), setup);
  let (received, reports) = (Numbers::default(), Arc::new(Mutex::new(Vec::new())));
  let listener = system.function_ref("reports", {
    let reports = Arc::clone(&reports);
    move |_sender, message| {
      let letter = message.downcast_ref::<DeadLetter>();
      let number = letter.and_then(|letter| letter.message().downcast_ref::<u32>()).map(u32::to_string);
      let inner = letter.and_then(|letter| letter.message().downcast_ref::<DeadLetter>());
      let inner =
        inner.and_then(|inner| inner.message().downcast_ref::<u32>()).map(|inner| format!("DeadLetter({inner})"));
      let warning = message.downcast_ref::<Warning>().and_then(|warning| warning.message().map(str::to_string));
      reports.lock().unwrap().extend(number.or(inner).or(warning.filter(|text| text.starts_with("dropping message"))));
    }
  });
  system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
  system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>());

  let actor = system.actor_of({
    let received = Arc::clone(&received);
    let props = Props::new(move || Recorder(Arc::clone(&received))).with_mailbox(MAILBOX);
    if let Some(dispatcher) = dispatcher {
      props.with_dispatcher(dispatcher)
    } else {
      props
    }
  });
  actor.tell(1_u32, system.dead_letters());
  let other = thread::spawn({
    let nobody = system.dead_letters();
    move || {
      at_the_queue.recv_timeout(dilated(5_000)).expect("the guardian moves the first message");
      actor.tell(second, nobody);
      // The move no longer listens when it has gone on by itself.
      match returned.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
  });
  system.run_until_idle();
  other.join().expect("the other thread ends");
  system.run_until_idle();
  let (received, reports) = (received.lock().unwrap().clone(), reports.lock().unwrap().clone());
  (received, reports)
}

#[test]
fn a_sender_gives_up_after_the_timeout_of_the_setup() {
  let setting = UnstartedPushTimeout::new(dilated(40));
  let reports = vec![WARNING.to_string(), 2.to_string()];
  assert_eq!(sends_during_the_move(Some(setting), dilated(3_000), None), (vec![1], reports));
}

/// A sender to an actor on the calling thread waits for the lock in the queue itself.
#[test]
fn a_sender_to_the_calling_thread_gives_up_after_the_timeout_of_the_setup() {
  let setting = UnstartedPushTimeout::new(dilated(40));
  let reports = vec![WARNING.to_string(), 2.to_string()];
  let sent = sends_during_the_move(Some(setting), dilated(3_000), Some(CALLING_THREAD_DISPATCHER_ID));
  assert_eq!(sent, (vec![1], reports));
}

/// The dead letters get a `DeadLetter` about whatever the sender gives up on, also when that is a
/// `DeadLetter`. Only the mailbox of a stopped actor drops one (`dispatch/Mailboxes.scala:69-72`).
#[test]
fn a_dead_letter_that_a_sender_gives_up_on_becomes_the_message_of_another_one() {
  let setting = UnstartedPushTimeout::new(dilated(40));
  let letter = Message::new(DeadLetter::new(2_u32, ActorRef::ignore(), ActorRef::ignore()));
  let warning = WARNING.replace("u32", type_name::<DeadLetter>());
  let sent = sends_one_during_the_move(letter, Some(setting), dilated(3_000), None);
  assert_eq!(sent, (vec![1], vec![warning, "DeadLetter(2)".to_string()]));
}

#[test]
fn a_sender_waits_for_the_move_until_then() {
  let setting = UnstartedPushTimeout::new(dilated(30_000));
  assert_eq!(sends_during_the_move(Some(setting), dilated(60), None), (vec![1, 2], vec![]));
}

#[test]
fn a_sender_waits_for_the_move_without_a_setup() {
  assert_eq!(sends_during_the_move(None, dilated(60), None), (vec![1, 2], vec![]));
}
