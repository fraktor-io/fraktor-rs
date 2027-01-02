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

//! An aggregate with a handler that returns effects (`DurableStateBehavior.scala:38-189`).

use alloc::{string::String, sync::Arc};
use core::num::NonZeroU64;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, UserValue};
use fraktor_actor_typed_kernel::{
  behavior::{BackoffSupervisorStrategy, Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_kernel::extension::DurableStateStoreSettings;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;

use super::{effect_runner::run_effect, Effect, ReplyEffect};
use crate::{
  behavior::UserStash,
  internal::NoOpSnapshotAdapter,
  state::{StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig},
  SnapshotAdapter,
};

type Handler<M, S> = dyn Fn(&S, &M, &StateSourcedEffector<S, M>) -> Effect<S> + Send + Sync;

/// An aggregate that stores its state, described by a handler from the state and a command to an
/// [`Effect`].
///
/// The handler borrows the command, because the aggregate still needs one that is stashed or
/// unhandled.
///
/// ```
/// # use fraktor_persistence_testkit as _;
/// use fraktor_actor_typed_kernel::behavior::Behavior;
/// use fraktor_persistence_port::PersistencePluginId;
/// use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
///
/// // `PersistenceSetup::with_durable_state_store` configures a store under this ID.
/// let store = PersistencePluginId::new("counters.state").expect("a plugin ID");
/// let _counter: Behavior<i32> =
///   DurableStateBehavior::new("counter", 0, |total, amount: &i32| Effect::persist(total + amount))
///     .with_durable_state_store_plugin_id(store)
///     .into_behavior();
/// ```
#[must_use]
pub struct DurableStateBehavior<M: 'static, S> {
  config: StateSourcedEffectorConfig<S>,
  handler: UserValue<Arc<Handler<M, S>>>,
}

impl<M, S> DurableStateBehavior<M, S>
where
  M: Clone + Send + 'static,
  S: Send + 'static,
{
  /// Describes the aggregate `persistence_id`, whose state goes to the default durable state store of
  /// the actor system as it is.
  ///
  /// `empty` is the state before the first write and after a deletion.
  ///
  /// # Panics
  ///
  /// Panics when `persistence_id` is blank, as [`StateSourcedEffectorConfig::new`] does.
  pub fn new<R: Into<Effect<S>>>(
    persistence_id: impl Into<String>,
    empty: S,
    handler: impl Fn(&S, &M) -> R + Send + Sync + 'static,
  ) -> Self
  where
    S: Clone + Sync,
  {
    // They come before the check of the ID, whose panic drops both.
    let (empty, handler) = (UserValue::new(empty), UserValue::new(handler));
    let handler = Self::handler(move |state, command, _| handler(state, command));
    let config = StateSourcedEffectorConfig::new(persistence_id, move || S::clone(&empty), NoOpSnapshotAdapter);
    Self { config, handler }
  }

  /// The same with a handler that has to decide about the reply to each command.
  ///
  /// # Panics
  ///
  /// Panics as [`new`](Self::new) does.
  ///
  /// ```compile_fail,E0277
  /// use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
  ///
  /// let _counter = DurableStateBehavior::with_enforced_replies("counter", 0, |total, amount: &i32| {
  ///   Effect::persist(total + amount)
  /// });
  /// ```
  pub fn with_enforced_replies<R: Into<ReplyEffect<S>>>(
    persistence_id: impl Into<String>,
    empty: S,
    handler: impl Fn(&S, &M) -> R + Send + Sync + 'static,
  ) -> Self
  where
    S: Clone + Sync,
  {
    Self::new(persistence_id, empty, move |state, command| handler(state, command).into())
  }

  /// Describes an aggregate by the configuration of its effector. The state need not be `Clone`.
  ///
  /// The last argument of the handler is for
  /// [`last_sequence_number`](Self::last_sequence_number). Its state is lent to the handler already.
  pub fn from_config<R: Into<Effect<S>>>(
    config: StateSourcedEffectorConfig<S>,
    handler: impl Fn(&S, &M, &StateSourcedEffector<S, M>) -> R + Send + Sync + 'static,
  ) -> Self {
    Self { config, handler: Self::handler(handler) }
  }

  /// Keeps `handler` in a form whose drop keeps a panic inside, whoever holds it last.
  fn handler<R: Into<Effect<S>>>(
    handler: impl Fn(&S, &M, &StateSourcedEffector<S, M>) -> R + Send + Sync + 'static,
  ) -> UserValue<Arc<Handler<M, S>>> {
    let handler = UserValue::new(handler);
    UserValue::new(Arc::new(move |state, command, effector| handler(state, command, effector).into()))
  }

  /// Returns the ID under which the store keeps the state.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.config.persistence_id
  }

  /// Returns the revision of the state, or of the write that is open.
  #[must_use]
  pub fn last_sequence_number(effector: &StateSourcedEffector<S, M>) -> u64 {
    effector.last_revision()
  }

  /// Handles the signals of the actor and of the recovery. The last argument of `handler` is the
  /// [`last_sequence_number`](Self::last_sequence_number).
  ///
  /// The answers mean what they mean in [`StateSourcedEffectorConfig::with_signal_handler`].
  pub fn receive_signal(
    mut self,
    handler: impl Fn(&S, &StateEffectorSignal, u64) -> Result<bool, ActorError> + Send + Sync + 'static,
  ) -> Self {
    self.config.signal_handler = DropOneByOne(Some(Arc::new(handler)));
    self
  }

  /// Selects a named durable state store, as
  /// [`StateSourcedEffectorConfig::with_durable_state_store_plugin_id`] does.
  pub fn with_durable_state_store_plugin_id(mut self, plugin_id: PersistencePluginId) -> Self {
    self.config = self.config.with_durable_state_store_plugin_id(plugin_id);
    self
  }

  /// Gives the settings of the named store at runtime, as
  /// [`StateSourcedEffectorConfig::with_durable_state_store_plugin_config`] does.
  pub fn with_durable_state_store_plugin_config(mut self, settings: DurableStateStoreSettings) -> Self {
    self.config = self.config.with_durable_state_store_plugin_config(settings);
    self
  }

  /// Sets the tag that the store keeps next to the state.
  pub fn with_tag(mut self, tag: impl Into<String>) -> Self {
    self.config = self.config.with_tag(tag);
    self
  }

  /// Sets what the store gets in place of the state.
  pub fn snapshot_adapter(mut self, adapter: impl SnapshotAdapter<S>) -> Self {
    self.config.snapshot_adapter = UserValue::new(Arc::new(adapter));
    self
  }

  /// Restarts the aggregate with backoff when the store fails. Without it the aggregate stops.
  pub fn on_persist_failure(mut self, strategy: BackoffSupervisorStrategy) -> Self {
    self.config = self.config.with_on_persist_failure(strategy);
    self
  }

  /// Limits the commands that wait for the store, and separately those that [`Effect::stash`] keeps.
  pub fn with_stash_capacity(mut self, capacity: NonZeroU64) -> Self {
    self.config = self.config.with_stash_capacity(capacity);
    self
  }

  /// Sets what happens to a command that finds its stash full.
  pub fn with_stash_overflow_strategy(mut self, strategy: TypedStashOverflowStrategy) -> Self {
    self.config = self.config.with_stash_overflow_strategy(strategy);
    self
  }

  /// Returns the behavior to spawn. Each actor gets a user stash of its own, outside the supervisor of
  /// [`on_persist_failure`](Self::on_persist_failure) (`DurableStateBehaviorImpl.scala:105-106`).
  pub fn into_behavior(self) -> Behavior<M> {
    let Self { config, handler } = self;
    let config = Arc::new(config);
    Behaviors::setup(move |_| {
      let capacity = usize::try_from(config.settings.stash_capacity.get());
      let stash = Arc::new(UserStash::new(capacity.unwrap_or(usize::MAX)));
      let handler = UserValue::new(Arc::clone(&handler));
      let (commands, settings) = (Arc::clone(&stash), Arc::clone(&config));
      StateSourcedEffector::behavior_with_user_stash(Arc::clone(&config), Some(stash), move |ctx, _, effector| {
        let handler = UserValue::new(Arc::clone(&handler));
        let (stash, settings) = (Arc::clone(&commands), Arc::clone(&settings));
        let running = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<M>, command: M| {
          // The handler may panic, and a second panic would end the process.
          let command = UserValue::new(command);
          let effect = effector.with_state(ctx, |state| handler(state, &command, &effector))?;
          run_effect(ctx, &effector, &stash, &settings, command, effect)
        });
        commands.resume(ctx, running)
      })
    })
  }
}
