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

//! A system whose journal, event adapters and durable state stores own values of the user. The test
//! drives it on its own thread.

use std::{
  future::{ready, Ready},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter, WriteEventAdapter},
  classic::{
    CommandContext, EventsourcedActor, InternalStashOverflowStrategy, PersistentActorBehavior, RecoveryContext,
    RecoveryEvent,
  },
  extension::{DurableStateStoreRegistry, DurableStateStoreSettings, Persistence, PersistenceSetup, PluginSettings},
  journal::inmem::{InmemJournal, InmemJournalSettings},
  snapshot::{NoSnapshotStore, SnapshotStore},
};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};

use super::{
  notes::{Held, Notes},
  part::Part,
};
use crate::manual_system::{HandClock, ManualBoundary};

const JOURNAL: &str = "held.journal";
const SNAPSHOTS: &str = "held.snapshots";
pub(super) const STORES: [&str; 2] = ["first.state", "second.state"];
pub(super) const EVERY_EVENT: &str = "java.lang.Object";

/// An adapter of the user that changes nothing.
pub(super) struct Adapter(#[expect(dead_code, reason = "only its drop matters")] pub(super) Held);

impl ReadEventAdapter for Adapter {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![event.clone()])
  }
}

impl WriteEventAdapter for Adapter {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok(String::new())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    Ok(event.clone())
  }
}

/// A store of the user that keeps nothing.
struct Store(#[expect(dead_code, reason = "only its drop matters")] Held);

impl DurableStateStorePort for Store {
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, _: &'a str) -> Self::GetFuture<'a> {
    ready(Ok((None, 0)))
  }

  fn upsert_object(&self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    ready(Ok(()))
  }

  fn delete_object<'a>(&'a self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }
}

pub(super) fn store(notes: &Notes) -> DurableStateStoreSettings {
  let held = notes.value(Part::StoreFactories);
  DurableStateStoreSettings::new(move |_, _| Ok(Store(held.make(Part::Stores))))
}

pub(super) fn journal(notes: &Notes) -> PluginSettings {
  let held = notes.value(Part::PluginFactories);
  PluginSettings::new(move |_, _| {
    let _: &Held = &held;
    Ok(InmemJournal::props(InmemJournalSettings::new()))
  })
}

pub(super) fn snapshots(notes: &Notes) -> PluginSettings {
  let held = notes.value(Part::PluginFactories);
  PluginSettings::new(move |_, _| {
    let _: &Held = &held;
    Ok(SnapshotStore::props(NoSnapshotStore::new))
  })
}

/// Two adapters that read every event, one after the other.
pub(super) fn adapters(notes: &Notes) -> EventAdapterSettings {
  let names = ["first", "second"];
  let adapters = names.into_iter().fold(EventAdapterSettings::new(), |settings, name| {
    let held = notes.value(Part::AdapterFactories);
    settings.with_adapter(name, move |_| Ok(EventAdapter::new(Adapter(held.make(Part::Adapters)))))
  });
  adapters.with_binding(EVERY_EVENT, names)
}

pub(super) fn reply(notes: &Notes) -> InternalStashOverflowStrategy {
  InternalStashOverflowStrategy::ReplyTo(Message::new(notes.value(Part::Response)))
}

pub(super) fn plugins(notes: &Notes) -> PersistenceSetup {
  let setup = PersistenceSetup::new()
    .with_plugin(JOURNAL, journal(notes).with_event_adapters(adapters(notes)))
    .with_plugin(SNAPSHOTS, snapshots(notes))
    .with_default_journal(JOURNAL)
    .with_default_internal_stash_overflow_strategy(reply(notes));
  STORES.into_iter().fold(setup, |setup, path| setup.with_durable_state_store(path, store(notes)))
}

fn system_of(notes: &Notes, setup: ActorSystemSetup) -> ActorSystem {
  let setup = setup
    .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let system = ActorSystem::with_setup("PluginDrop", Arc::new(ManualBoundary::new()), setup);
  system.set_event_sink(Arc::new(notes.clone()));
  system
}

/// A persistent actor that answers with a value of the user when its stash is full.
struct Member(Held);

impl PersistentActorBehavior for Member {
  fn persistence_id(&self) -> &str {
    "member"
  }

  fn internal_stash_overflow_strategy(&self) -> Option<InternalStashOverflowStrategy> {
    Some(InternalStashOverflowStrategy::ReplyTo(Message::new(self.0.make(Part::Member))))
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Ping;

struct Pong(Notes);

impl Actor for Pong {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.pong();
    Ok(())
  }
}

pub(super) struct Stage {
  /// What the test keeps of the plugins.
  setup: Option<PersistenceSetup>,
  system: Option<ActorSystem>,
  /// A system without those plugins.
  other: ActorSystem,
  ponger: ActorRef,
  pub(super) notes: Notes,
}

impl Stage {
  pub(super) fn new() -> Self {
    let notes = Notes::default();
    let mut other = system_of(&notes, ActorSystemSetup::empty());
    let its_notes = notes.clone();
    let ponger = other.actor_of(Props::new(move || Pong(its_notes.clone())));
    Self { setup: Some(plugins(&notes)), system: None, other, ponger, notes }
  }

  pub(super) fn start(&mut self) {
    let setup = self.setup.clone().expect("the test has the setup");
    self.system = Some(system_of(&self.notes, ActorSystemSetup::empty().with_setup(setup)));
  }

  pub(super) fn system(&self) -> &ActorSystem {
    self.system.as_ref().expect("the system runs")
  }

  fn run(&mut self) {
    self.system.as_mut().expect("the system runs").run_until_idle();
  }

  /// Starts a persistent actor, and stops it.
  pub(super) fn run_actor(&mut self) {
    let notes = self.notes.clone();
    let props = EventsourcedActor::props(move || Member(notes.value(Part::Member)));
    let system = self.system.as_mut().expect("the system runs");
    let actor = system.actor_of(props);
    system.run_until_idle();
    system.stop(&actor);
    system.run_until_idle();
    assert!(system.is_actor_terminated(&actor));
  }

  pub(super) fn registry(&self) -> KernelArc<DurableStateStoreRegistry> {
    DurableStateStoreRegistry::get(&self.system().downgrade()).expect("the registry")
  }

  fn persistence(&self) -> KernelArc<Persistence> {
    Persistence::get(&self.system().downgrade()).expect("the extension")
  }

  pub(super) fn look_up_stores(&self) {
    let registry = self.registry();
    STORES.into_iter().for_each(|path| drop(registry.durable_state_store_for(path).expect("a store")));
  }

  /// Creates the event adapters, but not the journal.
  pub(super) fn look_up_adapters(&mut self) {
    drop(self.persistence().adapters_for(JOURNAL).expect("the adapters"));
    self.run();
  }

  pub(super) fn start_plugins(&mut self) {
    let persistence = self.persistence();
    drop(persistence.journal_for(JOURNAL).expect("the journal"));
    drop(persistence.snapshot_store_for(SNAPSHOTS).expect("the snapshot store"));
    drop(persistence);
    self.run();
  }

  /// The test lets its own setup go.
  pub(super) fn release(&mut self) {
    drop(self.setup.take());
  }

  pub(super) fn end(&mut self) {
    drop(self.system().terminate());
    self.run();
    drop(self.system.take());
  }

  /// Whether the other system still answers.
  pub(super) fn others_run(&mut self) -> bool {
    let pongs = self.notes.pongs();
    self.ponger.tell(Ping, self.ponger.no_sender());
    self.other.run_until_idle();
    self.notes.pongs() == pongs + 1
  }
}

/// The values that nobody asked about do not disturb the end of a test.
impl Drop for Stage {
  fn drop(&mut self) {
    self.notes.arm(&[]);
  }
}
