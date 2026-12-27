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

//! Configuration of a state-sourced aggregate (`DurableStateBehaviorImpl.scala:70-84,181-235`).

use alloc::{string::String, sync::Arc};
use core::{num::NonZeroU64, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::behavior::BackoffSupervisorStrategy;
use fraktor_persistence_domain::{effector::TypedStashOverflowStrategy, PersistenceMode};
use fraktor_persistence_kernel::lifecycle::PersistenceConfig;
use fraktor_persistence_port::registry::ErasedDurableStateStore;

use super::StateEffectorSignal;
use crate::SnapshotAdapter;

type InitialState<S> = Arc<dyn Fn() -> S + Send + Sync>;
/// The last argument is the last revision.
type SignalHandler<S> = Arc<dyn Fn(&S, &StateEffectorSignal, u64) -> Result<bool, ActorError> + Send + Sync>;
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Configuration of a [`StateSourcedEffector`](super::StateSourcedEffector) with state `S`.
///
/// The state only has to be `Send`. The aggregate owns it, and lends it to a callback for as long as
/// the callback runs.
pub struct StateSourcedEffectorConfig<S> {
  pub(crate) persistence: PersistenceConfig,
  pub(super) initial_state: InitialState<S>,
  pub(super) store: Arc<dyn ErasedDurableStateStore>,
  pub(crate) snapshot_adapter: Arc<dyn SnapshotAdapter<S>>,
  pub(super) tag: String,
  pub(super) recovery_timeout: Option<Duration>,
  pub(super) on_persist_failure: Option<BackoffSupervisorStrategy>,
  pub(crate) signal_handler: Option<SignalHandler<S>>,
  pub(super) mode: PersistenceMode,
  pub(super) clock: Clock,
}

impl<S: Send + 'static> StateSourcedEffectorConfig<S> {
  /// Creates the configuration of the aggregate `persistence_id`, whose state `store` keeps.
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
    store: Arc<dyn ErasedDurableStateStore>,
    snapshot_adapter: impl SnapshotAdapter<S>,
  ) -> Self {
    let persistence_id = persistence_id.into();
    assert!(persistence_id.chars().any(|c| c > ' '), "persistenceId must not be empty");
    Self {
      persistence: PersistenceConfig::typed(persistence_id),
      initial_state: Arc::new(initial_state),
      store,
      snapshot_adapter: Arc::new(snapshot_adapter),
      tag: String::new(),
      recovery_timeout: None,
      on_persist_failure: None,
      signal_handler: None,
      mode: PersistenceMode::Persisted,
      clock: Arc::new(|| 0),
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
    self.signal_handler = Some(Arc::new(move |state, signal, _| handler(state, signal)));
    self
  }

  /// Sets where the state goes. The default is [`PersistenceMode::Persisted`], the store given to
  /// [`new`](Self::new).
  ///
  /// The aggregate behaves the same in every mode. With [`PersistenceMode::Ephemeral`] the actor
  /// system keeps the state in memory by persistence ID, and with [`PersistenceMode::Deferred`]
  /// nobody keeps it. Neither uses the store or a serializer.
  #[must_use]
  pub const fn with_mode(mut self, mode: PersistenceMode) -> Self {
    self.mode = mode;
    self
  }

  /// Sets the source of the timestamps of the stored records, in milliseconds since the Unix epoch.
  /// Without one the timestamp is `0`.
  #[must_use]
  pub fn with_clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
    self.clock = Arc::new(clock);
    self
  }
}
