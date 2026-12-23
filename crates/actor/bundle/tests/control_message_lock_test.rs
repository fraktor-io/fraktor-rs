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

//! A control-aware mailbox asks an envelope for the type of its message with
//! no lock held, so the envelope may use the system.
//!
//! In Pekko the mailbox tests `case envelope @ Envelope(_: ControlMessage, _)`
//! (`Mailbox.scala:900-904, 980-985`), which takes
//! no lock.

use core::{
  any::TypeId,
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};
use std::{
  sync::{mpsc, Arc, Mutex, Weak},
  thread,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::ControlMessage,
  message::{Message, MessageEnvelope},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const DISPATCHER: &str = "control-dispatcher";

struct Marked;

impl ControlMessage for Marked {}

/// What an envelope does while the mailbox asks for the type of its message.
type Reenter = fn(&ActorSystem, &ActorRef);

/// Carries a `Marked`, and runs `reenter` the first time it is asked for that.
struct Reentering {
  reenter: Reenter,
  system: Weak<ActorSystem>,
  actor: ActorRef,
  entered: AtomicBool,
}

impl MessageEnvelope for Reentering {
  type Message = Marked;

  fn message_type_id(&self) -> TypeId {
    if !self.entered.swap(true, Ordering::SeqCst) {
      let system = self.system.upgrade().expect("the system lives while the message is sent");
      (self.reenter)(&system, &self.actor);
    }
    TypeId::of::<Marked>()
  }
}

struct Recorder(Arc<Mutex<Vec<&'static str>>>);

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = message.downcast_ref::<&'static str>().copied().unwrap_or("envelope");
    self.0.lock().expect("no panic holds the record").push(text);
    Ok(())
  }
}

/// Sends `first`, and then an envelope that reenters, to an actor with a
/// mailbox of `kind`, and returns what the actor handles, in order.
fn handled(kind: MailboxKind, reenter: Reenter) -> Vec<&'static str> {
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher(DISPATCHER, MailboxDefinition::default()).set_dispatcher_mailbox_kind(DISPATCHER, kind);
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("ControlMessageLockTest", Arc::new(ChannelBoundary::new()), setup);
  let record = Arc::new(Mutex::new(Vec::new()));
  let recorder = Arc::clone(&record);
  let actor = system.actor_of(Props::new(move || Recorder(Arc::clone(&recorder))).with_dispatcher(DISPATCHER));
  system.run_until_idle();

  let system = Arc::new(system);
  actor.tell("first", actor.no_sender());
  let envelope =
    Reentering { reenter, system: Arc::downgrade(&system), actor: actor.clone(), entered: AtomicBool::new(false) };
  actor.tell(Message::from_envelope(envelope), actor.no_sender());
  let mut system = Arc::into_inner(system).expect("nothing else holds the system");
  system.run_until_idle();
  let handled = record.lock().expect("no panic holds the record").clone();
  handled
}

/// Runs `handled` on a thread of its own, so that a lock it waits for forever
/// fails the test instead of hanging it.
fn assert_handles(reenter: Reenter, expected: &[&str]) {
  for kind in [MailboxKind::UnboundedControlAware, MailboxKind::BoundedControlAware] {
    let name = format!("{kind:?}");
    let (sender, received) = mpsc::channel();
    let _detached = thread::spawn(move || sender.send(handled(kind, reenter)));
    let handled = received.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)));
    assert_eq!(handled.as_deref(), Ok(expected), "{name}");
  }
}

#[test]
fn an_envelope_may_register_its_control_message_while_it_is_sent() {
  assert_handles(|system, _actor| system.register_control_message::<Marked>(), &["envelope", "first"]);
}

#[test]
fn an_envelope_may_send_to_a_control_aware_mailbox_while_it_is_sent() {
  assert_handles(|_system, actor| actor.tell("inner", actor.no_sender()), &["first", "inner", "envelope"]);
}
