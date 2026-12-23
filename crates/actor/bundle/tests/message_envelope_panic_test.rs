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

//! What a panic of an envelope costs while the kernel asks it for a type.
//!
//! Pekko asks with a type test, which cannot throw, so no test of it is
//! ported. The places of the question are Pekko's: the receive timeout is
//! looked at outside the `try` of `ActorCell.invoke` (`ActorCell.scala:568-585`),
//! so an exception there is no failure of the actor. It leaves `Mailbox.run`,
//! whose `finally` schedules the mailbox again (`Mailbox.scala:262-272`), and
//! the system logs it (`ActorSystem.scala:875-880`). Only an actor with a
//! receive timeout looks (`ReceiveTimeout.scala:88-93`).

use core::{any::TypeId, time::Duration};
use std::{
  any::Any,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::FatalErrorSettings, ActorSystem},
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind},
    logging::{EventSink, LogEvent, LogLevel},
    receive_timeout::ReceiveTimeoutSetting,
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::{Message, MessageEnvelope},
};

const DISPATCHER: &str = "control-dispatcher";

type Record = Arc<Mutex<Vec<String>>>;

fn note(record: &Record, text: &str) {
  record.lock().expect("no panic holds the record").push(text.to_owned());
}

fn noted(record: &Record) -> Vec<String> {
  record.lock().expect("no panic holds the record").clone()
}

/// Panics when it is asked for the type of its message.
struct Nameless;

impl MessageEnvelope for Nameless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    panic!("no message type")
  }
}

/// Names its message, and panics when the receive timeout is looked at.
struct Timeless;

impl MessageEnvelope for Timeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic!("no receive timeout type")
  }
}

/// Records its starts and what it handles.
struct Recorder {
  record: Record,
  timeout: ReceiveTimeoutSetting,
}

impl Actor for Recorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    note(&self.record, "started");
    if self.timeout != ReceiveTimeoutSetting::Undefined {
      context.set_receive_timeout(self.timeout);
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    note(&self.record, message.downcast_ref::<&'static str>().copied().unwrap_or("envelope"));
    Ok(())
  }
}

#[derive(Default)]
struct Errors(Record);

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let text = event.message().unwrap_or("no text");
      let cause = event.cause_message().unwrap_or("no cause");
      note(&self.0, &format!("{}: {text}: {cause}", event.log_source()));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Sends an envelope between two messages to an actor with `timeout`, and
/// returns what the actor did and the errors that were logged.
fn receive_between(timeout: ReceiveTimeoutSetting) -> (Vec<String>, Vec<String>) {
  // A panic that ends the system shows in this process instead of ending it.
  let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
  let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
  let errors = Arc::new(Errors::default());
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let record = Record::default();
  let recorder = Arc::clone(&record);
  let actor = system.actor_of(Props::new(move || Recorder { record: Arc::clone(&recorder), timeout }));
  actor.tell("before", actor.no_sender());
  actor.tell(Message::from_envelope(Timeless), actor.no_sender());
  actor.tell("after", actor.no_sender());
  system.run_until_idle();
  assert!(!system.is_terminated(), "the system goes on");
  (noted(&record), noted(&errors.0))
}

#[test]
fn an_envelope_that_panics_for_the_receive_timeout_is_lost_and_its_actor_goes_on() {
  let (record, errors) = receive_between(ReceiveTimeoutSetting::Finite(Duration::from_secs(3600)));
  assert_eq!(record, ["started", "before", "after"]);
  let [error] = errors.as_slice() else { panic!("one error is logged, got {errors:?}") };
  assert!(error.starts_with("ActorSystem(EnvelopePanicTest): Uncaught error from the run of [fraktor://"), "{error}");
  assert!(error.ends_with("]: no receive timeout type"), "{error}");
}

#[test]
fn an_actor_without_a_receive_timeout_does_not_ask_an_envelope_for_it() {
  let (record, errors) = receive_between(ReceiveTimeoutSetting::Undefined);
  assert_eq!(record, ["started", "before", "envelope", "after"]);
  assert_eq!(errors, Vec::<String>::new());
}

#[test]
fn a_control_aware_mailbox_takes_messages_after_an_envelope_panicked_in_it() {
  for kind in [MailboxKind::UnboundedControlAware, MailboxKind::BoundedControlAware] {
    let name = format!("{kind:?}");
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher(DISPATCHER, MailboxDefinition::default()).set_dispatcher_mailbox_kind(DISPATCHER, kind);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("EnvelopePanicTest", Arc::new(ChannelBoundary::new()), setup);
    let record = Record::default();
    let recorder = Arc::clone(&record);
    let props =
      Props::new(move || Recorder { record: Arc::clone(&recorder), timeout: ReceiveTimeoutSetting::Undefined });
    let actor = system.actor_of(props.with_dispatcher(DISPATCHER));
    system.run_until_idle();
    actor.tell("before", actor.no_sender());
    // Pekko swallows and logs an exception of a send (`Dispatch.scala:138-150`).
    // Here it can reach the sender, which this test leaves open.
    let _sent = catch_unwind(AssertUnwindSafe(|| {
      actor.tell(Message::from_envelope(Nameless), actor.no_sender());
    }));
    actor.tell("after", actor.no_sender());
    system.run_until_idle();
    assert_eq!(noted(&record), ["started", "before", "after"], "{name}");
  }
}
