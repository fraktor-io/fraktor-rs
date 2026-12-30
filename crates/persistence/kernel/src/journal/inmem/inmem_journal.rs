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

//! The journal that keeps its events in memory (`InmemJournal.scala:70-161`).

use alloc::{boxed::Box, format, vec::Vec};
use core::{cell::RefCell, fmt::Display};

use fraktor_actor_kernel::kernel::{
  actor::{
    extension::ExtensionError,
    logging::{LogClass, LogLevel, LogPublisher},
    scheduler::{Scheduler, TaskExecutor},
    supervision::ActorError,
    ActorContext, Props,
  },
  event::EventStream,
  message::Message,
  serialization::{Serialization, SerializationError, SerializationExtension, Serializers},
  sync::{Arc, LendCell},
};
use fraktor_actor_port::execution_host;

use super::{
  inmem_messages::InmemMessages,
  protocol::{MessageWithMeta, ReplayWithMeta},
  InmemJournalOperation, InmemJournalSettings,
};
use crate::{
  adapter::PersistentRepr,
  catch_panic::catch_panic,
  extension::PluginSettings,
  journal::{
    call::pause,
    protocol::{AtomicWrite, ReplayResponse},
    AsyncWriteJournal, EventJournal, EventJournalFuture, EventRecoveryCallback,
  },
};

/// Keeps events in memory, for tests only.
///
/// It keeps each event as the object that was persisted, so an event needs no serializer. With
/// [`with_test_serialization`](InmemJournalSettings::with_test_serialization) it first serializes the
/// event and reads it back, and a write fails when the event does not survive that. The events before it
/// stay stored.
///
/// It publishes an [`InmemJournalOperation`] to the event stream of the system for each event that it
/// stores and for each deletion, so that a test can verify them. The events belong to one start of the
/// journal actor and are gone after a restart.
pub struct InmemJournal {
  settings: InmemJournalSettings,
  messages: LendCell<RefCell<InmemMessages>>,
  serialization: Arc<Serialization>,
  event_stream: EventStream,
  log: LogPublisher,
  scheduler: Arc<dyn Scheduler>,
  dispatcher: Arc<dyn TaskExecutor>,
}

impl InmemJournal {
  /// The path that [`PersistenceSetup`](crate::extension::PersistenceSetup) stores this journal under
  /// (`reference.conf:262`).
  pub const PLUGIN_ID: &str = "pekko.persistence.journal.inmem";

  /// Returns the recipe of the journal actor.
  #[must_use]
  pub fn props(settings: InmemJournalSettings) -> Props {
    AsyncWriteJournal::props_for_events(
      move |context| Self::start(settings, context),
      |journal: &Self, context, message| Ok(journal.receive_plugin_internal(context, message)),
    )
  }

  /// Returns the settings of the plugin with the defaults of its section (`reference.conf:262-273`).
  #[must_use]
  pub fn plugin_settings() -> PluginSettings {
    PluginSettings::new(|_, _| Ok(Self::props(InmemJournalSettings::new())))
  }

  fn start(settings: InmemJournalSettings, context: &ActorContext<'_>) -> Result<Self, ExtensionError> {
    let serialization = context.system().extension(&SerializationExtension)?;
    let event_stream = context
      .event_stream()
      .ok_or_else(|| ExtensionError::new("MissingEventStream", "the in-memory journal publishes its operations"))?;
    let address = context.self_ref().path().root().address().clone();
    let source = format!("InmemJournal({}://{})", address.protocol(), address.system());
    let log = LogPublisher::new(&event_stream, &source, LogClass::new(0));
    Ok(Self {
      settings,
      messages: LendCell::new(RefCell::new(InmemMessages::default())),
      serialization,
      event_stream,
      log,
      scheduler: context.scheduler(),
      dispatcher: context.dispatcher(),
    })
  }

  fn with<R>(&self, access: impl FnOnce(&mut InmemMessages) -> R) -> R {
    let messages = self.messages.lend().expect("nobody takes the events out");
    let result = access(&mut messages.borrow_mut());
    result
  }

  /// Checks, stores and publishes one event. No lock is held while a subscriber gets it.
  fn store(&self, event: &PersistentRepr) -> Result<(), ActorError> {
    if self.settings.test_serialization() {
      self.verify_serialization(&event.payload)?;
    }
    let now = execution_host().wall_clock_millis().and_then(|now| u64::try_from(now).ok());
    // The tags of an event are for those who query a journal. Pekko drops them here, too.
    let stored =
      PersistentRepr { timestamp_millis: now.unwrap_or(event.timestamp_millis), tags: Vec::new(), ..event.clone() };
    self.with(|messages| messages.add(stored));
    self.event_stream.publish(InmemJournalOperation::Write {
      event: event.payload.clone(),
      tags: event.tags.clone(),
      persistence_id: Arc::clone(&event.persistence_id),
      sequence_nr: event.sequence_nr,
    });
    Ok(())
  }

  /// Serializes `event` and reads it back (`InmemJournal.scala:152-160`).
  fn verify_serialization(&self, event: &Message) -> Result<(), SerializationError> {
    let bytes = self.serialization.serialize(event)?;
    let serializer = self.serialization.find_serializer_for(event)?;
    let manifest = Serializers::manifest_for(serializer.as_ref(), event, self.serialization.types())?;
    self.serialization.deserialize(&bytes, serializer.identifier(), &manifest).map(drop)
  }

  /// Answers a [`ReplayWithMeta`] in the turn of the actor (`InmemJournal.scala:139-150`).
  fn receive_plugin_internal(&self, context: &mut ActorContext<'_>, message: Message) -> Option<Message> {
    let Some(request) = message.downcast_ref::<ReplayWithMeta>() else {
      return Some(message);
    };
    let ReplayWithMeta { from_sequence_nr: from, to_sequence_nr: to, max, persistence_id, reply_to } = request;
    if self.log.is_debug_enabled() {
      self.log.log::<&dyn Display>(LogLevel::Debug, "ReplayWithMeta {} {} {} {}", &[from, to, max, persistence_id]);
    }
    let (events, highest_sequence_nr) = self
      .with(|messages| (messages.read(persistence_id, *from, *to, *max), messages.highest_sequence_nr(persistence_id)));
    for persistent in events {
      reply_to.tell(MessageWithMeta { persistent, meta: None }, context.self_ref());
    }
    reply_to.tell(ReplayResponse::RecoverySuccess { highest_sequence_nr }, context.self_ref());
    None
  }
}

impl EventJournal for InmemJournal {
  fn write_messages(&self, writes: Vec<AtomicWrite>) -> EventJournalFuture<'_, Vec<Result<(), ActorError>>> {
    Box::pin(async move {
      catch_panic(|| writes.iter().flat_map(AtomicWrite::payload).try_for_each(|event| self.store(event)))?;
      let delay = self.settings.delay_writes();
      if !delay.is_zero() {
        pause(delay, Arc::clone(&self.scheduler), Arc::clone(&self.dispatcher)).await?;
      }
      Ok(Vec::new())
    })
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: EventRecoveryCallback,
  ) -> EventJournalFuture<'a, ()> {
    Box::pin(async move {
      let events = self.with(|messages| messages.read(persistence_id, from_sequence_nr, to_sequence_nr, max));
      events.into_iter().try_for_each(recovery_callback)
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> EventJournalFuture<'a, ()> {
    Box::pin(async move {
      let (to_sequence_nr, deleted) = self.with(|messages| messages.delete_to(persistence_id, to_sequence_nr));
      drop(deleted);
      let persistence_id = Arc::from(persistence_id);
      self.event_stream.publish(InmemJournalOperation::Delete { persistence_id, to_sequence_nr });
      Ok(())
    })
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> EventJournalFuture<'a, u64> {
    Box::pin(async move { Ok(self.with(|messages| messages.highest_sequence_nr(persistence_id))) })
  }
}
