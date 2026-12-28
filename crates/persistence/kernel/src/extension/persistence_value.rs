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
use core::{cell::RefCell, ops::RangeInclusive};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::WeakActorSystem,
    extension::{Extension, ExtensionError},
    logging::{LogClass, LogLevel, LogPublisher},
  },
  sync::{Arc, LendCell},
};
use fraktor_persistence_kernel_domain::slice::{PersistenceIdHash, SliceRanges, NUMBER_OF_SLICES};

use super::{
  lazy_value::LazyValue,
  plugin_holder::PluginHolder,
  plugin_holder_extension_id::PluginHolderExtensionId,
  termination_drain::{CallDrainTracker, PluginRegistry, PluginStart},
  PersistenceExtension, PersistenceSettings, PersistenceSetup, PluginLookupError, PluginSettings, SliceRangeError,
};
use crate::{
  adapter::EventAdapters, classic::InternalStashOverflowStrategy, journal::JournalSettings,
  permitter::RecoveryPermitter, snapshot::SnapshotStoreSettings,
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
  drains: PluginRegistry,
  recovery_permitter: ActorRef,
  default_snapshot_store: LazyValue<String>,
  /// Every path that was looked up, in the order of the first lookups.
  looked_up: LendCell<RefCell<Vec<Arc<PluginHolderExtensionId>>>>,
  log: Option<LogPublisher>,
}

impl Extension for Persistence {}

impl Persistence {
  /// Fixed number of deterministic persistence slices (`Persistence.scala:455-462`).
  pub const NUMBER_OF_SLICES: usize = NUMBER_OF_SLICES;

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

  /// Deterministically computes the slice in `0..Self::NUMBER_OF_SLICES` for `persistence_id`
  /// (`Persistence.scala:469-470`, `SliceRangesSpec.scala:32-36`).
  #[must_use]
  pub fn slice_for_id(persistence_id: &str) -> usize {
    persistence_id.encode_utf16().fold(PersistenceIdHash::EMPTY, PersistenceIdHash::with_unit).slice()
  }

  /// Splits `0..Self::NUMBER_OF_SLICES` into `number_of_ranges` contiguous inclusive ranges
  /// (`Persistence.scala:479-487`, `SliceRangesSpec.scala:47-50`).
  ///
  /// # Errors
  ///
  /// Returns [`SliceRangeError::InvalidNumberOfRanges`] when `number_of_ranges` is zero or does
  /// not evenly divide [`Self::NUMBER_OF_SLICES`].
  pub fn split_slice_ranges(number_of_ranges: usize) -> Result<Vec<RangeInclusive<usize>>, SliceRangeError> {
    let ranges = SliceRanges::new(number_of_ranges)
      .ok_or(SliceRangeError::InvalidNumberOfRanges { number_of_ranges, number_of_slices: Self::NUMBER_OF_SLICES })?;
    Ok((0..number_of_ranges).filter_map(|index| ranges.bounds(index)).map(|(first, last)| first..=last).collect())
  }

  /// Returns the fixed total number of persistence slices (`1024`, `Persistence.scala:462`).
  #[must_use]
  pub const fn number_of_slices(&self) -> usize {
    Self::NUMBER_OF_SLICES
  }

  /// Returns the deterministic slice in `0..self.number_of_slices()` for `persistence_id`
  /// (`Persistence.scala:469-470`).
  #[must_use]
  pub fn slice_for_persistence_id(&self, persistence_id: &str) -> usize {
    Self::slice_for_id(persistence_id)
  }

  /// Splits the total number of slices into `number_of_ranges` inclusive ranges
  /// (`Persistence.scala:479-487`).
  ///
  /// # Errors
  ///
  /// Returns [`SliceRangeError::InvalidNumberOfRanges`] when `number_of_ranges` is zero or does
  /// not evenly divide [`Self::NUMBER_OF_SLICES`].
  pub fn slice_ranges(&self, number_of_ranges: usize) -> Result<Vec<RangeInclusive<usize>>, SliceRangeError> {
    Self::split_slice_ranges(number_of_ranges)
  }

  /// Returns the extension-level [`PersistenceSettings`] (`Persistence.scala:263`).
  #[must_use]
  pub const fn settings(&self) -> &PersistenceSettings {
    &self.setup.settings
  }

  /// Returns the default internal stash overflow strategy (`Persistence.scala:253-261`).
  #[must_use]
  pub const fn default_internal_stash_overflow_strategy(&self) -> &InternalStashOverflowStrategy {
    &self.setup.default_internal_stash_overflow_strategy
  }

  /// Returns `max-concurrent-recoveries` (`Persistence.scala:229-231`).
  #[must_use]
  pub const fn max_concurrent_recoveries(&self) -> usize {
    self.setup.max_concurrent_recoveries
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
      drains: PluginRegistry::install(system)?,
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
  pub fn adapters_for(&self, journal_plugin_id: &str) -> Result<Arc<EventAdapters>, PluginLookupError> {
    self.adapters_for_with_config(journal_plugin_id, None)
  }

  /// Returns the event adapters of the journal at `journal_plugin_id` using optional
  /// `journal_plugin_config` supplied at runtime (`Persistence.scala:309-313`).
  ///
  /// # Errors
  ///
  /// Fails when the journal is not configured or its event adapters cannot be created.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn adapters_for_with_config(
    &self,
    journal_plugin_id: &str,
    journal_plugin_config: Option<&PluginSettings>,
  ) -> Result<Arc<EventAdapters>, PluginLookupError> {
    let config_path = self.journal_path(journal_plugin_id)?;
    Ok(self.holder_for_with_config(config_path, "Journal", journal_plugin_config)?.adapters())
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
  pub fn journal_for(&self, journal_plugin_id: &str) -> Result<ActorRef, PluginLookupError> {
    self.journal_for_with_config(journal_plugin_id, None)
  }

  /// Returns the journal actor at `journal_plugin_id` using optional runtime plugin
  /// settings (`Persistence.scala:362-368`).
  ///
  /// # Errors
  ///
  /// Fails when the journal is not configured or its actor cannot be created.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn journal_for_with_config(
    &self,
    journal_plugin_id: &str,
    journal_plugin_config: Option<&PluginSettings>,
  ) -> Result<ActorRef, PluginLookupError> {
    let config_path = self.journal_path(journal_plugin_id)?;
    self.actor_for_with_config(config_path, "Journal", journal_plugin_config)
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
  pub fn snapshot_store_for(&self, snapshot_plugin_id: &str) -> Result<ActorRef, PluginLookupError> {
    self.snapshot_store_for_with_config(snapshot_plugin_id, None)
  }

  /// Returns the snapshot store actor at `snapshot_plugin_id` using optional runtime plugin
  /// settings (`Persistence.scala:379-385`).
  ///
  /// # Errors
  ///
  /// Fails when the snapshot store is not configured or its actor cannot be created.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn snapshot_store_for_with_config(
    &self,
    snapshot_plugin_id: &str,
    snapshot_plugin_config: Option<&PluginSettings>,
  ) -> Result<ActorRef, PluginLookupError> {
    if !snapshot_plugin_id.is_empty() {
      return self.actor_for_with_config(snapshot_plugin_id, "Snapshot store", snapshot_plugin_config);
    }
    let default = self.default_snapshot_store.get_or_create(|| self.find_default_snapshot_store())?;
    self.actor_for_with_config(&default, "Snapshot store", snapshot_plugin_config)
  }

  /// Returns the [`JournalSettings`] of the journal at `journal_plugin_id`, or of the
  /// default journal when the id is empty (`Persistence.journalConfigFor`,
  /// `BehaviorSetup.scala:134-137`).
  ///
  /// Hidden, because Pekko keeps it for its own modules (`private[pekko]`).
  ///
  /// # Errors
  ///
  /// Fails when the journal is not configured.
  #[doc(hidden)]
  pub fn journal_settings_for(&self, journal_plugin_id: &str) -> Result<JournalSettings, PluginLookupError> {
    self.journal_settings_for_with_config(journal_plugin_id, None)
  }

  /// Returns the [`JournalSettings`] of the journal at `journal_plugin_id` using optional runtime
  /// plugin settings (`Persistence.scala:334-340`).
  ///
  /// # Errors
  ///
  /// Fails when the journal is not configured.
  pub fn journal_settings_for_with_config(
    &self,
    journal_plugin_id: &str,
    journal_plugin_config: Option<&PluginSettings>,
  ) -> Result<JournalSettings, PluginLookupError> {
    let config_path = self.journal_path(journal_plugin_id)?;
    Ok(self.holder_for_with_config(config_path, "Journal", journal_plugin_config)?.settings().journal().clone())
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
  pub fn snapshot_store_settings_for(
    &self,
    snapshot_plugin_id: &str,
  ) -> Result<SnapshotStoreSettings, PluginLookupError> {
    self.snapshot_store_settings_for_with_config(snapshot_plugin_id, None)
  }

  /// Returns the [`SnapshotStoreSettings`] of the snapshot store at `snapshot_plugin_id` using
  /// optional runtime plugin settings (`Persistence.scala:379-385`).
  ///
  /// # Errors
  ///
  /// Fails when the snapshot store is not configured.
  pub fn snapshot_store_settings_for_with_config(
    &self,
    snapshot_plugin_id: &str,
    snapshot_plugin_config: Option<&PluginSettings>,
  ) -> Result<SnapshotStoreSettings, PluginLookupError> {
    if !snapshot_plugin_id.is_empty() {
      return Ok(
        self
          .holder_for_with_config(snapshot_plugin_id, "Snapshot store", snapshot_plugin_config)?
          .settings()
          .snapshot_store()
          .clone(),
      );
    }
    let default = self.default_snapshot_store.get_or_create(|| self.find_default_snapshot_store())?;
    Ok(
      self
        .holder_for_with_config(&default, "Snapshot store", snapshot_plugin_config)?
        .settings()
        .snapshot_store()
        .clone(),
    )
  }

  /// Returns `journal_plugin_id`, or the default journal in place of an empty
  /// one. Only who needs the default has to configure it, and the default path
  /// must exist in the system's setup (`Persistence.scala:230-236`).
  fn journal_path<'a>(&'a self, journal_plugin_id: &'a str) -> Result<&'a str, PluginLookupError> {
    if !journal_plugin_id.is_empty() {
      return Ok(journal_plugin_id);
    }
    if self.setup.journal.is_empty() {
      return Err(PluginLookupError::DefaultJournalNotConfigured);
    }
    self.plugin(&self.setup.journal, "Journal")?;
    Ok(&self.setup.journal)
  }

  fn find_default_snapshot_store(&self) -> Result<String, PluginLookupError> {
    let configured = &self.setup.snapshot_store;
    if configured.is_empty() {
      self.log(LogLevel::Warning, NO_DEFAULT_SNAPSHOT_STORE, &[]);
      return Ok(NO_SNAPSHOT_STORE.to_owned());
    }
    self.plugin(configured, "Snapshot store")?;
    Ok(configured.clone())
  }

  fn plugin(&self, config_path: &str, plugin_type: &'static str) -> Result<&PluginSettings, PluginLookupError> {
    self
      .setup
      .plugins
      .get(config_path)
      .ok_or_else(|| PluginLookupError::ConfigurationNotFound { plugin_type, config_path: config_path.to_owned() })
  }

  fn actor_for_with_config(
    &self,
    config_path: &str,
    plugin_type: &'static str,
    additional_config: Option<&PluginSettings>,
  ) -> Result<ActorRef, PluginLookupError> {
    let holder = self.holder_for_with_config(config_path, plugin_type, additional_config)?;
    Ok(self.start(&holder, config_path)?.actor.clone())
  }

  fn start(&self, holder: &PluginHolder, config_path: &str) -> Result<Arc<PluginStart>, ExtensionError> {
    holder.actor(&self.system, &self.drains, config_path, |factory| {
      self.log(LogLevel::Debug, "Create plugin: {} {}", &[config_path, factory]);
    })
  }

  pub(crate) const fn publishes_plugin_commands(&self) -> bool {
    self.setup.settings.publish_plugin_commands()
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
  pub(crate) fn plugin_of(
    &self,
    actor: &ActorRef,
  ) -> Result<(Arc<PluginHolder>, Arc<PluginStart>, CallDrainTracker), PluginLookupError> {
    for id in self.with_looked_up(|ids| ids.clone()) {
      // Once the hook owns the starts, finish the published actor's construction
      // without creating an unrelated actor for an earlier adapters-only lookup.
      let other = id.config_path() != actor.path().name();
      if other && self.drains.closed() {
        continue;
      }
      let holder = self.holder(&id)?;
      let slot = match self.start(&holder, id.config_path()) {
        | Err(_) if other && self.drains.closed() => continue,
        | result => result?,
      };
      if slot.actor == *actor {
        let drain = self.drains.participate(&slot);
        return Ok((holder, slot, drain));
      }
    }
    Err(PluginLookupError::UnknownPluginActor { actor: actor.to_string() })
  }

  fn holder_for_with_config(
    &self,
    config_path: &str,
    plugin_type: &'static str,
    additional_config: Option<&PluginSettings>,
  ) -> Result<Arc<PluginHolder>, PluginLookupError> {
    let settings = additional_config
      .or_else(|| self.setup.plugins.get(config_path))
      .ok_or_else(|| PluginLookupError::ConfigurationNotFound { plugin_type, config_path: config_path.to_owned() })?;
    let id = self.with_looked_up(|ids| {
      let known = ids.iter().find(|id| id.config_path() == config_path).cloned();
      known.unwrap_or_else(|| {
        let id = Arc::new(PluginHolderExtensionId::new(config_path, settings));
        ids.push(Arc::clone(&id));
        id
      })
    });
    Ok(self.holder(&id)?)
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

fn publisher(system: &WeakActorSystem) -> Option<LogPublisher> {
  let dead_letters = system.dead_letters();
  let address = dead_letters.path().root().address().clone();
  let source = format!("Persistence({}://{})", address.protocol(), address.system());
  system.event_stream().map(|stream| LogPublisher::new(&stream, &source, LogClass::new(0)))
}
