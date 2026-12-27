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

//! A system with a journal actor that only the replay drives, so that nothing happens
//! between two steps.

use std::{
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::IllegalStateException,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapterSettings, PersistentRepr},
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{AtomicWrite, PersistentEnvelope},
    AsyncWriteJournal, JournalSettings,
  },
};

use super::held_journal::HeldJournal;
use crate::manual_system::{HandClock, ManualBoundary};

const JOURNAL: &str = "held";

/// Makes the journal actor fail.
pub(super) struct Crash;

type Messages = Arc<Mutex<Vec<Message>>>;

/// The persistent actor, which keeps what it gets.
struct Listener(Messages);

impl Actor for Listener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("the messages").push(message);
    Ok(())
  }
}

pub(super) struct JournalWorld {
  system: ActorSystem,
  clock: HandClock,
  journal: ActorRef,
  listener: ActorRef,
  messages: Messages,
  pub(super) held: HeldJournal,
}

impl JournalWorld {
  pub(super) fn new(held: HeldJournal, settings: JournalSettings) -> Self {
    Self::with_adapters(held, settings, EventAdapterSettings::new())
  }

  pub(super) fn with_adapters(held: HeldJournal, settings: JournalSettings, adapters: EventAdapterSettings) -> Self {
    let created = held.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let created = created.clone();
      Ok(AsyncWriteJournal::props_with_plugin_internal(
        move || created.clone(),
        |_, _, message| {
          if message.is::<Crash>() {
            return Err(IllegalStateException::new("the replay says so".into()).into());
          }
          Ok(Some(message))
        },
      ))
    });
    let setup =
      PersistenceSetup::new().with_plugin(JOURNAL, plugin.with_journal(settings).with_event_adapters(adapters));
    let setup = ActorSystemSetup::empty().with_setup(setup);
    let clock = HandClock::default();
    let mut system = ActorSystem::with_setup(
      "JournalWorld",
      Arc::new(ManualBoundary::new()),
      (setup).with_setup(ClockSetup::new(Arc::new(clock.clone()))),
    );
    let messages = Messages::default();
    let kept = Arc::clone(&messages);
    let listener = system.actor_of(Props::new(move || Listener(Arc::clone(&kept))));
    let persistence = Persistence::get(&system.downgrade()).expect("the extension");
    let journal = persistence.journal_for(JOURNAL).expect("the journal");
    system.run_until_idle();
    Self { system, clock, journal, listener, messages, held }
  }

  pub(super) fn listener(&self) -> ActorRef {
    self.listener.clone()
  }

  /// Sends `message` from the persistent actor.
  pub(super) fn tell<M: Send + Sync + 'static>(&self, message: M) {
    self.journal.tell(message, self.listener());
  }

  pub(super) fn pass(&self, time: Duration) {
    self.clock.pass(time);
  }

  /// Lets the system do all that it can, and returns what the persistent actor got.
  pub(super) fn settle(&mut self) -> Vec<Message> {
    self.system.run_until_idle();
    mem::take(&mut *self.messages.lock().expect("the messages"))
  }
}

pub(super) fn write_of(persistence_id: &str, sequence_nr: u64) -> PersistentEnvelope {
  let event = PersistentRepr {
    persistence_id: persistence_id.into(),
    sequence_nr,
    writer_uuid: "writer".into(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(format!("event {sequence_nr}")),
    sender: None,
  };
  PersistentEnvelope::Atomic(AtomicWrite::new(vec![KernelArc::new(event)]).expect("one event"))
}
