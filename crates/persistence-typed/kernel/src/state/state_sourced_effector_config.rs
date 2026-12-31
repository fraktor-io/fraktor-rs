// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Configuration of a [`StateSourcedEffector`](super::StateSourcedEffector). The settings mean the same
//! as those of Pekko's `DurableStateBehavior` (`DurableStateBehaviorImpl.scala:70-84,181-235`).

use alloc::{string::String, sync::Arc};
use core::{num::NonZeroU64, time::Duration};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne};
use fraktor_actor_typed_kernel::behavior::BackoffSupervisorStrategy;
use fraktor_persistence_kernel::extension::DurableStateStoreSettings;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::{effector::TypedStashOverflowStrategy, identity::PersistenceId};

use super::StateEffectorSignal;
use crate::{internal::UserValue, PersistenceConfig, SnapshotAdapter};

type InitialState<S> = Arc<dyn Fn() -> S + Send + Sync>;
/// The last argument is the last revision.
type SignalHandler<S> = Arc<dyn Fn(&S, &StateEffectorSignal, u64) -> Result<bool, ActorError> + Send + Sync>;
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Configuration of a [`StateSourcedEffector`](super::StateSourcedEffector) with state `S`.
///
/// The state only has to be `Send`. The aggregate owns it, and lends it to a callback for as long as
/// the callback runs.
///
/// The last owner drops each closure and the adapter by itself, and keeps a panic of the drop inside.
pub struct StateSourcedEffectorConfig<S> {
  pub(crate) persistence: PersistenceConfig,
  pub(super) initial_state: UserValue<InitialState<S>>,
  pub(super) store_plugin_id: Option<PersistencePluginId>,
  pub(super) store_plugin_config: DropOneByOne<Option<DurableStateStoreSettings>>,
  pub(crate) snapshot_adapter: UserValue<Arc<dyn SnapshotAdapter<S>>>,
  pub(super) tag: String,
  pub(super) recovery_timeout: Option<Duration>,
  pub(super) on_persist_failure: Option<BackoffSupervisorStrategy>,
  pub(crate) signal_handler: DropOneByOne<Option<SignalHandler<S>>>,
  pub(super) clock: UserValue<Clock>,
}

impl<S: Send + 'static> StateSourcedEffectorConfig<S> {
  /// Creates the configuration of the aggregate `persistence_id`, whose state the default durable
  /// state store of the actor system keeps.
  ///
  /// `initial_state` makes the state of an aggregate that has nothing stored, and the one after a
  /// deletion. `snapshot_adapter` converts the state to and from the message that the serialization
  /// of the actor system writes.
  ///
  /// # Panics
  ///
  /// Panics when `persistence_id` is empty or contains only characters up to U+0020, matching
  /// Pekko (`PersistenceId.scala:159-160`).
  pub fn new(
    persistence_id: impl Into<String>,
    initial_state: impl Fn() -> S + Send + Sync + 'static,
    snapshot_adapter: impl SnapshotAdapter<S>,
  ) -> Self {
    // They come before the check of the ID, whose panic would drop them.
    let initial_state: UserValue<InitialState<S>> = UserValue::new(Arc::new(initial_state));
    let snapshot_adapter: UserValue<Arc<dyn SnapshotAdapter<S>>> = UserValue::new(Arc::new(snapshot_adapter));
    let Ok(persistence_id) = PersistenceId::of_unique_id(persistence_id) else {
      panic!("persistenceId must not be empty");
    };
    let persistence_id = String::from(persistence_id);
    Self {
      persistence: PersistenceConfig::typed(persistence_id),
      initial_state,
      store_plugin_id: None,
      store_plugin_config: DropOneByOne(None),
      snapshot_adapter,
      tag: String::new(),
      recovery_timeout: None,
      on_persist_failure: None,
      signal_handler: DropOneByOne(None),
      clock: UserValue::new(Arc::new(|| 0)),
    }
  }

  /// Sets the tag that the store keeps next to the state, for queries
  /// (`DurableStateBehavior.withTag`).
  #[must_use]
  pub fn with_tag(mut self, tag: impl Into<String>) -> Self {
    self.tag = tag.into();
    self
  }

  /// Limits how many commands wait while the state is loaded or written
  /// (`DurableStateBehavior.withStashCapacity`). The default is
  /// [`PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY`].
  #[must_use]
  pub const fn with_stash_capacity(mut self, capacity: NonZeroU64) -> Self {
    self.persistence.stash_capacity = Some(capacity);
    self
  }

  /// Sets what happens to a command that finds the stash full. By default a warning names the
  /// command and a dropped event is published. The other policy fails the actor.
  #[must_use]
  pub const fn with_stash_overflow_strategy(mut self, strategy: TypedStashOverflowStrategy) -> Self {
    self.persistence.stash_overflow_strategy = strategy.into_general_strategy();
    self
  }

  /// Sets how long the store may take to return the state. Without one,
  /// `PersistenceSettings::state_recovery_timeout` of the actor system applies
  /// (`DurableStateSettings.scala:76-83`).
  #[must_use]
  pub const fn with_recovery_timeout(mut self, timeout: Duration) -> Self {
    self.recovery_timeout = Some(timeout);
    self
  }

  /// Restarts the aggregate with backoff after a
  /// [`DurableStateStoreError`](super::DurableStateStoreError), and keeps the commands that wait
  /// (`DurableStateBehavior.scala:163-179`). Without it the error stops the actor.
  ///
  /// After a failed write nobody knows what the store holds, so the aggregate cannot resume.
  #[must_use]
  pub fn with_on_persist_failure(mut self, strategy: BackoffSupervisorStrategy) -> Self {
    self.on_persist_failure = Some(strategy);
    self
  }

  /// Sets the handler of signals (`DurableStateBehavior.receiveSignal`). It sees the state that the
  /// store has confirmed, or the initial one until the state is loaded.
  ///
  /// Return `Ok(true)` when the signal was handled, `Ok(false)` to leave it unhandled, or `Err(error)`
  /// to fail. An error is only logged before the aggregate handles commands, except after
  /// [`DurableStateSignal::RecoveryCompleted`](super::DurableStateSignal::RecoveryCompleted).
  #[must_use]
  pub fn with_signal_handler(
    mut self,
    handler: impl Fn(&S, &StateEffectorSignal) -> Result<bool, ActorError> + Send + Sync + 'static,
  ) -> Self {
    self.signal_handler = DropOneByOne(Some(Arc::new(move |state, signal, _| handler(state, signal))));
    self
  }

  /// Selects a named durable state store instead of the default one
  /// (`DurableStateBehavior.withDurableStateStorePluginId`).
  ///
  /// The [`DurableStateStoreRegistry`](fraktor_persistence_kernel::extension::DurableStateStoreRegistry)
  /// looks the store up when the actor starts, and the actor fails when it finds none.
  #[must_use]
  pub fn with_durable_state_store_plugin_id(mut self, plugin_id: PersistencePluginId) -> Self {
    self.store_plugin_id = Some(plugin_id);
    self
  }

  /// Gives the settings of the named store at runtime, before those in the `PersistenceSetup` of the
  /// actor system (`DurableStateBehavior.withDurableStateStorePluginConfig`).
  ///
  /// They count for the first actor that uses the plugin ID in an actor system. Later ones share its
  /// store. The default store cannot be given here.
  #[must_use]
  pub fn with_durable_state_store_plugin_config(mut self, settings: DurableStateStoreSettings) -> Self {
    self.store_plugin_config = DropOneByOne(Some(settings));
    self
  }

  /// Sets the source of the timestamps of the stored records, in milliseconds since the Unix epoch.
  /// Without one the timestamp is `0`.
  #[must_use]
  pub fn with_clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
    self.clock = UserValue::new(Arc::new(clock));
    self
  }
}
