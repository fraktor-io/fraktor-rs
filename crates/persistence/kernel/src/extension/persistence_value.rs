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

//! The persistence plugins of one actor system.

use alloc::{
  borrow::ToOwned,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::WeakActorSystem,
    extension::{Extension, ExtensionError},
    logging::{LogClass, LogLevel, LogPublisher},
  },
  sync::{Arc, LendCell},
};

use super::{
  lazy_value::LazyValue, plugin_holder::PluginHolder, plugin_holder_extension_id::PluginHolderExtensionId,
  PersistenceExtension, PersistenceSetup, PluginSettings,
};
use crate::{
  adapter::EventAdapters, journal::JournalSettings, permitter::RecoveryPermitter, snapshot::SnapshotStoreSettings,
};

/// The plugin that takes the place of a snapshot store that is not configured.
const NO_SNAPSHOT_STORE: &str = "pekko.persistence.no-snapshot-store";

const NO_DEFAULT_SNAPSHOT_STORE: &str = "No default snapshot store configured! To configure a default \
                                         snapshot-store plugin set the `pekko.persistence.snapshot-store.plugin` \
                                         key. For details see 'reference.conf'";

/// Finds the journals and the snapshot stores of an actor system.
///
/// Mirrors the lookups of the class `Persistence`
/// (`Persistence.scala:230-253,268-316,362-425`). Each plugin is
/// one actor below `/system`, whoever asks for it and however many ask at the
/// same time. Its actor starts when a persistent actor needs it, or together
/// with this extension when [`PersistenceSetup`] says so.
pub struct Persistence {
  system: WeakActorSystem,
  setup: PersistenceSetup,
  recovery_permitter: ActorRef,
  default_snapshot_store: LazyValue<String>,
  /// Every path that was looked up, in the order of the first lookups.
  looked_up: LendCell<RefCell<Vec<Arc<PluginHolderExtensionId>>>>,
  log: Option<LogPublisher>,
}

impl Extension for Persistence {}

impl Persistence {
  /// Returns the extension of `system` and creates it for the first caller.
  ///
  /// Other callers wait until the first one is done, so a plugin that starts
  /// with the extension may ask for it, too.
  ///
  /// # Errors
  ///
  /// Returns the failure of a plugin that starts with the extension. The system
  /// keeps this failure and returns it to every later caller.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn get(system: &WeakActorSystem) -> Result<Arc<Self>, ExtensionError> {
    system.register_extension_with(&PersistenceExtension, Self::create)
  }

  pub(super) fn create(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    let setup = system.read_setup(|setup| setup.get::<PersistenceSetup>().cloned()).flatten().unwrap_or_default();
    let recovery_permitter = system
      .system_actor_of(RecoveryPermitter::props(setup.max_concurrent_recoveries), "recoveryPermitter")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    let persistence = Self {
      system: system.clone(),
      setup,
      recovery_permitter,
      default_snapshot_store: LazyValue::new(),
      looked_up: LendCell::new(RefCell::new(Vec::new())),
      log: publisher(system),
    };
    for id in &persistence.setup.auto_start_journals {
      persistence.log(LogLevel::Info, "Auto-starting journal plugin `{}`", &[id]);
      persistence.journal_for(id)?;
    }
    for id in &persistence.setup.auto_start_snapshot_stores {
      persistence.log(LogLevel::Info, "Auto-starting snapshot store `{}`", &[id]);
      persistence.snapshot_store_for(id)?;
    }
    Ok(persistence)
  }

  /// Returns the system actor that bounds how many persistent actors recover at the
  /// same time (`/system/recoveryPermitter`, `Persistence.scala:229-232`).
  ///
  /// Hidden, because Pekko keeps it for its own modules (`private[pekko]`).
  #[doc(hidden)]
  #[must_use]
  pub fn recovery_permitter(&self) -> ActorRef {
    self.recovery_permitter.clone()
  }

  /// Returns the event adapters of the journal at `journal_plugin_id`, or of
  /// the default journal when the id is empty. This does not start the journal.
  ///
  /// # Errors
  ///
  /// Fails when the journal is not configured or its event adapters cannot be
  /// created. A failure of the event adapters is kept for later calls.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn adapters_for(&self, journal_plugin_id: &str) -> Result<Arc<EventAdapters>, ExtensionError> {
    let config_path = self.journal_path(journal_plugin_id)?;
    Ok(self.holder_for(config_path, "Journal")?.adapters())
  }

  /// Returns the journal actor at `journal_plugin_id`, or the default journal
  /// when the id is empty.
  ///
  /// Hidden, because Pekko keeps it for its own modules (`private[pekko]`).
  ///
  /// # Errors
  ///
  /// Fails as [`adapters_for`](Self::adapters_for) does, and when the actor
  /// cannot be created. The next call tries that again.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  #[doc(hidden)]
  pub fn journal_for(&self, journal_plugin_id: &str) -> Result<ActorRef, ExtensionError> {
    self.actor_for(self.journal_path(journal_plugin_id)?, "Journal")
  }

  /// Returns the snapshot store actor at `snapshot_plugin_id`, or the default
  /// snapshot store when the id is empty.
  ///
  /// Hidden, because Pekko keeps it for its own modules (`private[pekko]`).
  ///
  /// # Errors
  ///
  /// Fails as [`journal_for`](Self::journal_for) does.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  #[doc(hidden)]
  pub fn snapshot_store_for(&self, snapshot_plugin_id: &str) -> Result<ActorRef, ExtensionError> {
    if !snapshot_plugin_id.is_empty() {
      return self.actor_for(snapshot_plugin_id, "Snapshot store");
    }
    let default = self.default_snapshot_store.get_or_create(|| self.find_default_snapshot_store())?;
    self.actor_for(&default, "Snapshot store")
  }

  /// Returns the [`JournalSettings`] of the journal at `journal_plugin_id`, or of the
  /// default journal when the id is empty (`Persistence.journalConfigFor`, `BehaviorSetup.scala:134-137`).
  ///
  /// Hidden, because Pekko keeps it for its own modules (`private[pekko]`).
  ///
  /// # Errors
  ///
  /// Fails when the journal is not configured.
  #[doc(hidden)]
  pub fn journal_settings_for(&self, journal_plugin_id: &str) -> Result<JournalSettings, ExtensionError> {
    let config_path = self.journal_path(journal_plugin_id)?;
    Ok(self.plugin(config_path, "Journal")?.journal().clone())
  }

  /// Returns the [`SnapshotStoreSettings`] of the snapshot store at `snapshot_plugin_id`,
  /// or of the default snapshot store when the id is empty (`Persistence.configFor`,
  /// `BehaviorSetup.scala:88-91`).
  ///
  /// Hidden, because Pekko keeps it for its own modules (`private[pekko]`).
  ///
  /// # Errors
  ///
  /// Fails when the snapshot store is not configured.
  #[doc(hidden)]
  pub fn snapshot_store_settings_for(&self, snapshot_plugin_id: &str) -> Result<SnapshotStoreSettings, ExtensionError> {
    if !snapshot_plugin_id.is_empty() {
      return Ok(self.plugin(snapshot_plugin_id, "Snapshot store")?.snapshot_store().clone());
    }
    let default = self.default_snapshot_store.get_or_create(|| self.find_default_snapshot_store())?;
    Ok(self.plugin(&default, "Snapshot store")?.snapshot_store().clone())
  }

  /// Returns `journal_plugin_id`, or the default journal in place of an empty
  /// one. Only who needs the default has to configure it.
  fn journal_path<'a>(&'a self, journal_plugin_id: &'a str) -> Result<&'a str, ExtensionError> {
    if !journal_plugin_id.is_empty() {
      return Ok(journal_plugin_id);
    }
    if self.setup.journal.is_empty() {
      return Err(illegal_argument("Default journal plugin is not configured, see 'reference.conf'".to_owned()));
    }
    Ok(&self.setup.journal)
  }

  fn find_default_snapshot_store(&self) -> Result<String, ExtensionError> {
    let configured = &self.setup.snapshot_store;
    if configured.is_empty() {
      self.log(LogLevel::Warning, NO_DEFAULT_SNAPSHOT_STORE, &[]);
      return Ok(NO_SNAPSHOT_STORE.to_owned());
    }
    self.plugin(configured, "Snapshot store")?;
    Ok(configured.clone())
  }

  fn plugin(&self, config_path: &str, plugin_type: &str) -> Result<&PluginSettings, ExtensionError> {
    self
      .setup
      .plugins
      .get(config_path)
      .ok_or_else(|| illegal_argument(format!("{plugin_type} plugin [{config_path}] configuration doesn't exist.")))
  }

  fn actor_for(&self, config_path: &str, plugin_type: &str) -> Result<ActorRef, ExtensionError> {
    self.start(&*self.holder_for(config_path, plugin_type)?, config_path)
  }

  fn start(&self, holder: &PluginHolder, config_path: &str) -> Result<ActorRef, ExtensionError> {
    holder.actor(&self.system, config_path, |factory| {
      self.log(LogLevel::Debug, "Create plugin: {} {}", &[config_path, factory]);
    })
  }

  pub(crate) const fn publishes_plugin_commands(&self) -> bool {
    self.setup.publish_plugin_commands
  }

  /// Returns what belongs to the plugin whose actor is `actor`.
  ///
  /// A plugin calls this while it starts (`adaptersFor` and `configFor` with an
  /// actor, `Persistence.scala:319-326,346-352`). As in Pekko, the search goes
  /// through the paths that were looked up before and starts their actors on
  /// the way. So a plugin of which only the event adapters were asked for
  /// starts, and one that cannot be created fails every plugin behind it.
  /// Pekko walks more than four paths in the order of a hash table. Here the
  /// order is always that of the lookups.
  pub(crate) fn plugin_of(&self, actor: &ActorRef) -> Result<Arc<PluginHolder>, ExtensionError> {
    for id in self.with_looked_up(|ids| ids.clone()) {
      let holder = self.holder(&id)?;
      if self.start(&holder, id.config_path())? == *actor {
        return Ok(holder);
      }
    }
    Err(illegal_argument(format!("Unknown plugin actor {actor}")))
  }

  fn holder_for(&self, config_path: &str, plugin_type: &str) -> Result<Arc<PluginHolder>, ExtensionError> {
    let settings = self.plugin(config_path, plugin_type)?;
    let id = self.with_looked_up(|ids| {
      let known = ids.iter().find(|id| id.config_path() == config_path).cloned();
      known.unwrap_or_else(|| {
        let id = Arc::new(PluginHolderExtensionId::new(config_path, settings));
        ids.push(Arc::clone(&id));
        id
      })
    });
    self.holder(&id)
  }

  fn holder(&self, id: &PluginHolderExtensionId) -> Result<Arc<PluginHolder>, ExtensionError> {
    self.system.register_extension_with(id, |system| PluginHolder::new(system, id.settings()))
  }

  fn with_looked_up<R>(&self, access: impl FnOnce(&mut Vec<Arc<PluginHolderExtensionId>>) -> R) -> R {
    let ids = self.looked_up.lend().expect("nobody takes the paths out");
    let mut ids = ids.borrow_mut();
    access(&mut ids)
  }

  fn log(&self, level: LogLevel, template: &str, args: &[&str]) {
    if let Some(log) = &self.log {
      log.log(level, template, args);
    }
  }
}

fn illegal_argument(message: String) -> ExtensionError {
  ExtensionError::new("IllegalArgumentException", message)
}

fn publisher(system: &WeakActorSystem) -> Option<LogPublisher> {
  let dead_letters = system.dead_letters();
  let address = dead_letters.path().root().address().clone();
  let source = format!("Persistence({}://{})", address.protocol(), address.system());
  system.event_stream().map(|stream| LogPublisher::new(&stream, &source, LogClass::new(0)))
}
