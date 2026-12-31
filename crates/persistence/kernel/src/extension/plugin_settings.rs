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

//! The settings of one persistence plugin.

use alloc::{
  boxed::Box,
  string::{String, ToString},
};
use core::{any::type_name, fmt};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, extension::ExtensionError, Props},
  dispatch::DEFAULT_DISPATCHER_ID,
  drop_one_by_one::DropOneByOne,
  sync::Arc,
};

use crate::{adapter::EventAdapterSettings, journal::JournalSettings, snapshot::SnapshotStoreSettings};

type PluginFactory = dyn Fn(&WeakActorSystem, &PluginSettings, &str) -> Result<Props, ExtensionError> + Send + Sync;

/// What the configuration of a journal or a snapshot store holds below the path
/// of the plugin.
///
/// A Rust program has no class loader, so a factory stands where the
/// configuration of Pekko names the class of the plugin actor. What only one
/// plugin knows belongs to its factory.
#[derive(Clone)]
pub struct PluginSettings {
  /// Always there. The drop of what the factory of the user captured may panic.
  create: DropOneByOne<Option<Arc<PluginFactory>>>,
  factory_name: &'static str,
  dispatcher: String,
  event_adapters: EventAdapterSettings,
  journal: JournalSettings,
  snapshot_store: SnapshotStoreSettings,
}

impl PluginSettings {
  /// Creates the settings of a plugin whose actor runs on the default
  /// dispatcher and that has no event adapters.
  ///
  /// `create` describes the actor of the plugin. Like the constructor of a
  /// plugin in Pekko (`Persistence.scala:405-419`), it gets the settings of the
  /// plugin and the path that they are stored under.
  pub fn new<F>(create: F) -> Self
  where
    F: Fn(&Self, &str) -> Result<Props, ExtensionError> + Send + Sync + 'static,
  {
    Self::from_factory(Box::new(move |_, settings, path| create(settings, path)), type_name::<F>())
  }

  /// Creates the settings that [`new`](Self::new) does, for a plugin that needs
  /// its actor system before its actor starts.
  ///
  /// `create` also gets the system, which a plugin in Pekko reaches through
  /// `context.system`, for example to look up the dispatcher of its file work
  /// (`LocalSnapshotStore.scala:47`).
  pub fn new_with_system<F>(create: F) -> Self
  where
    F: Fn(&WeakActorSystem, &Self, &str) -> Result<Props, ExtensionError> + Send + Sync + 'static,
  {
    Self::from_factory(Box::new(create), type_name::<F>())
  }

  fn from_factory(create: Box<PluginFactory>, factory_name: &'static str) -> Self {
    Self {
      create: DropOneByOne(Some(Arc::from(create))),
      factory_name,
      dispatcher: DEFAULT_DISPATCHER_ID.to_string(),
      event_adapters: EventAdapterSettings::new(),
      journal: JournalSettings::new(),
      snapshot_store: SnapshotStoreSettings::new(),
    }
  }

  /// Runs the plugin on the dispatcher called `dispatcher`, as
  /// `plugin-dispatcher` does.
  #[must_use]
  pub fn with_dispatcher(mut self, dispatcher: &str) -> Self {
    self.dispatcher = dispatcher.to_string();
    self
  }

  /// Returns the id of the dispatcher that the plugin runs on.
  #[must_use]
  pub fn dispatcher(&self) -> &str {
    &self.dispatcher
  }

  /// Uses `event_adapters` for the events of a journal.
  #[must_use]
  pub fn with_event_adapters(mut self, event_adapters: EventAdapterSettings) -> Self {
    self.event_adapters = event_adapters;
    self
  }

  /// Uses `journal` for the actor of a journal. A snapshot store ignores it.
  #[must_use]
  pub const fn with_journal(mut self, journal: JournalSettings) -> Self {
    self.journal = journal;
    self
  }

  /// Uses `snapshot_store` for the actor of a snapshot store. A journal ignores it.
  #[must_use]
  pub const fn with_snapshot_store(mut self, snapshot_store: SnapshotStoreSettings) -> Self {
    self.snapshot_store = snapshot_store;
    self
  }

  /// Returns the journal settings configured for this plugin.
  #[must_use]
  pub const fn journal(&self) -> &JournalSettings {
    &self.journal
  }

  /// Returns the snapshot store settings configured for this plugin.
  #[must_use]
  pub const fn snapshot_store(&self) -> &SnapshotStoreSettings {
    &self.snapshot_store
  }

  pub(super) const fn event_adapters(&self) -> &EventAdapterSettings {
    &self.event_adapters
  }

  pub(super) const fn factory_name(&self) -> &'static str {
    self.factory_name
  }

  pub(super) fn props(&self, system: &WeakActorSystem, config_path: &str) -> Result<Props, ExtensionError> {
    let create = self.create.as_ref().expect("nobody takes the factory out");
    Ok(create(system, self, config_path)?.with_dispatcher(&self.dispatcher))
  }
}

impl fmt::Debug for PluginSettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("PluginSettings")
      .field("factory", &self.factory_name)
      .field("dispatcher", &self.dispatcher)
      .field("event_adapters", &self.event_adapters)
      .field("journal", &self.journal)
      .field("snapshot_store", &self.snapshot_store)
      .finish()
  }
}
