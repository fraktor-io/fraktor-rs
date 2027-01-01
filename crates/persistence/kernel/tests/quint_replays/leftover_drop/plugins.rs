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

//! The journals of the test, which share one [`HeldJournal`].

use std::sync::mpsc::channel;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter, WriteEventAdapter},
  extension::{PersistenceSetup, PluginSettings},
  journal::{inmem::InmemJournal, AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
};

use super::{held_journal::HeldJournal, notes::Notes, place::Place};
use crate::gated_store::GatedStore;

pub(super) const HELD_JOURNAL: &str = "held-journal";
pub(super) const ADAPTING_JOURNAL: &str = "adapting-journal";
/// Its replay filter fails.
pub(super) const FAILING_JOURNAL: &str = "failing-journal";
/// Its second read adapter fails.
pub(super) const SPLITTING_JOURNAL: &str = "splitting-journal";
/// It stores bytes, and no serializer knows what its adapter writes.
pub(super) const SERIALIZING_JOURNAL: &str = "serializing-journal";
/// It keeps events in memory until a test ends it.
pub(super) const ENDED_JOURNAL: &str = "ended-journal";

/// Fails the journal, whose supervisor restarts it.
pub(super) struct FailJournal;

/// An event that [`Adapter`] writes.
#[derive(Clone, Copy)]
pub(super) enum Part {
  Value,
  Failure,
}

impl Part {
  /// Two values, and the failure behind them.
  pub(super) const ALL: [Self; 3] = [Self::Value, Self::Value, Self::Failure];
}

/// Writes a value of the user in place of an event.
struct Adapter(Notes, Place);

impl WriteEventAdapter for Adapter {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok(String::new())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    match event.downcast_ref::<Part>().expect("a part of the test") {
      | Part::Value => Ok(self.0.value(self.1).into_message()),
      | Part::Failure => Err(ActorError::message("the adapter fails")),
    }
  }
}

/// Reads two values of the user out of an event.
struct Splits(Notes);

impl ReadEventAdapter for Splits {
  fn from_journal(&self, _: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok([(); 2].map(|()| self.0.value(Place::FailedReadAdapter).into_message()).into())
  }
}

struct Fails;

impl ReadEventAdapter for Fails {
  fn from_journal(&self, _: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Err(ActorError::message("the adapter fails"))
  }
}

/// Binds an adapter that writes the values of `place` to every event.
fn writes(notes: &Notes, place: Place) -> EventAdapterSettings {
  let notes = notes.clone();
  EventAdapterSettings::new()
    .with_adapter("values", move |_| Ok(EventAdapter::write_only(Adapter(notes.clone(), place))))
    .with_binding("java.lang.Object", ["values"])
}

fn reads(notes: &Notes) -> EventAdapterSettings {
  let notes = notes.clone();
  EventAdapterSettings::new()
    .with_adapter("splits", move |_| Ok(EventAdapter::read_only(Splits(notes.clone()))))
    .with_adapter("fails", |_| Ok(EventAdapter::read_only(Fails)))
    .with_binding("java.lang.Object", ["splits", "fails"])
}

/// A journal that takes bytes. Nothing reaches its store.
fn serializing() -> PluginSettings {
  let store = GatedStore::new(channel().0, channel().0);
  PluginSettings::new(move |_, _| {
    let store = store.clone();
    Ok(AsyncWriteJournal::props(move || store.clone()))
  })
}

fn plugin(journal: &HeldJournal, mode: ReplayFilterMode) -> PluginSettings {
  let journal = journal.clone();
  let settings = PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props_for_events(
      move |_| Ok(journal.clone()),
      |_, _, message| {
        if message.is::<FailJournal>() {
          Err(ActorError::message("the journal fails"))
        } else {
          Ok(Some(message))
        }
      },
    ))
  });
  settings.with_journal(JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(mode)))
}

pub(super) fn plugins(journal: &HeldJournal, notes: &Notes) -> PersistenceSetup {
  let unfiltered = || plugin(journal, ReplayFilterMode::Off);
  PersistenceSetup::new()
    .with_plugin(HELD_JOURNAL, plugin(journal, ReplayFilterMode::RepairByDiscardOld))
    .with_plugin(FAILING_JOURNAL, plugin(&journal.with_failing_filter(), ReplayFilterMode::Fail))
    .with_plugin(ADAPTING_JOURNAL, unfiltered().with_event_adapters(writes(notes, Place::FailedWriteAdapter)))
    .with_plugin(SPLITTING_JOURNAL, unfiltered().with_event_adapters(reads(notes)))
    .with_plugin(SERIALIZING_JOURNAL, serializing().with_event_adapters(writes(notes, Place::FailedSerializer)))
    .with_plugin(ENDED_JOURNAL, InmemJournal::plugin_settings())
    .with_default_journal(HELD_JOURNAL)
}
