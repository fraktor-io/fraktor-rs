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

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::{
  mem,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, error::IllegalStateException, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc as KernelArc,
};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{AtomicWrite, PersistentEnvelope},
    AsyncWriteJournal, JournalSettings,
  },
};

use super::held_journal::HeldJournal;

const JOURNAL: &str = "held";

/// Makes the journal actor fail.
pub(super) struct Crash;

#[derive(Clone, Default)]
struct HandClock(Arc<AtomicU64>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

type Messages = Arc<Mutex<Vec<Message>>>;

/// The persistent actor, which keeps what it gets.
struct Listener(Messages);

impl Actor for Listener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("the messages").push(message);
    Ok(())
  }
}

/// A boundary without background threads, so `run_until_idle` drives every actor and
/// detached future turn deterministically on the calling thread.
struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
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
    let setup = PersistenceSetup::new().with_plugin(JOURNAL, plugin.with_journal(settings));
    let setup = ActorSystemSetup::empty().with_setup(setup);
    let clock = HandClock::default();
    let mut system = ActorSystem::with_setup(
      "JournalWorld",
      Arc::new(ManualBoundary(ChannelBoundary::new())),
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
    let millis = u64::try_from(time.as_millis()).expect("a short time");
    self.clock.0.fetch_add(millis, Ordering::SeqCst);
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
    manifest: String::new(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(format!("event {sequence_nr}")),
    sender: None,
  };
  PersistentEnvelope::Atomic(AtomicWrite::new(vec![KernelArc::new(event)]).expect("one event"))
}
