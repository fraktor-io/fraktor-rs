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

//! Typed event sourcing with effect-returning command handlers.

use alloc::{string::String, sync::Arc, vec::Vec};
use core::num::NonZeroU64;
use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, UserValue};
use fraktor_actor_typed_kernel::{
  behavior::{BackoffSupervisorStrategy, Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::{effector::TypedStashOverflowStrategy, event_sourcing::RetentionCriteria};

use super::{effect_runner::dispatch, identity_adapter::IdentityAdapter, user_stash::UserStash, Effect, ReplyEffect};
use crate::{
  signal::EffectorSignal, EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig, JournalFailureError,
  SnapshotAdapter,
};

type Handler<M, E, S> = dyn Fn(&S, &M, &EventSourcedEffector<S, E, M>) -> Effect<E, S> + Send + Sync;

/// An effect-returning command handler backed by one effector per spawned actor.
/// Commands are borrowed so a stashed or unhandled command retains its original payload.
#[must_use]
pub struct EventSourcedBehavior<M: 'static, E, S> {
  config: EventSourcedEffectorConfig<S, E>,
  handler: UserValue<Arc<Handler<M, E, S>>>,
}

impl<M, E, S> EventSourcedBehavior<M, E, S>
where
  M: Clone + Send + 'static,
  E: Send + 'static,
  S: Clone + Send + Sync + 'static,
{
  /// Create a behavior that stores events in their native representation.
  ///
  /// # Panics
  /// Panics if the persistence identifier is blank.
  pub fn new<R: Into<Effect<E, S>>>(
    id: impl Into<String>,
    empty: S,
    command: impl Fn(&S, &M) -> R + Send + Sync + 'static,
    event: impl Fn(S, &E) -> S + Send + Sync + 'static,
  ) -> Self
  where
    E: Clone + Sync,
  {
    // They come before the check of the ID, whose panic drops all three.
    let (empty, command, event) = (UserValue::new(empty), UserValue::new(command), UserValue::new(event));
    let handler = Self::handler(move |s, m, _| command(s, m));
    let config = EventSourcedEffectorConfig::new(id, move || S::clone(&empty), event.into_inner(), IdentityAdapter);
    Self { config, handler }
  }

  /// Require every command to choose a reply, defer it, or stash the command.
  ///
  /// # Panics
  /// Panics if the persistence identifier is blank.
  ///
  /// ```compile_fail
  /// use fraktor_persistence_typed_kernel::behavior::{Effect,EventSourcedBehavior};
  /// let b = EventSourcedBehavior::<(),i32,i32>::with_enforced_replies(
  ///   "count",0,|_,_| Effect::persist(1),|s,e|s+e);
  /// ```
  pub fn with_enforced_replies<R: Into<ReplyEffect<E, S>>>(
    id: impl Into<String>,
    empty: S,
    command: impl Fn(&S, &M) -> R + Send + Sync + 'static,
    event: impl Fn(S, &E) -> S + Send + Sync + 'static,
  ) -> Self
  where
    E: Clone + Sync,
  {
    Self::new(id, empty, move |s, m| command(s, m).into(), event)
  }

  /// Use an existing configuration, including adapters for move-only events.
  /// The last argument gives the handler access to the current sequence number.
  pub fn from_config<R: Into<Effect<E, S>>>(
    config: EventSourcedEffectorConfig<S, E>,
    command: impl Fn(&S, &M, &EventSourcedEffector<S, E, M>) -> R + Send + Sync + 'static,
  ) -> Self {
    Self { config, handler: Self::handler(command) }
  }

  /// Keeps `command` in a form whose drop keeps a panic inside, whoever holds it last.
  fn handler<R: Into<Effect<E, S>>>(
    command: impl Fn(&S, &M, &EventSourcedEffector<S, E, M>) -> R + Send + Sync + 'static,
  ) -> UserValue<Arc<Handler<M, E, S>>> {
    let command = UserValue::new(command);
    UserValue::new(Arc::new(move |s, m, handle| command(s, m, handle).into()))
  }

  /// The journal identity shared by writes and recovery.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.config.persistence_id
  }

  /// The sequence number of the last event, as a command handler and its side effects read it.
  ///
  /// It moves to each event before the event handler runs, and the signal handler and the event handler
  /// get it as an argument: see [`receive_signal`](Self::receive_signal) and
  /// [`EventSourcedEffectorConfig::new_with_sequence_number`].
  #[must_use]
  pub fn last_sequence_number(handle: &EventSourcedEffector<S, E, M>) -> u64 {
    handle.last_sequence_nr()
  }

  /// Set the journal representation.
  pub fn event_adapter(mut self, adapter: impl EventAdapter<E>) -> Self {
    self.config.adapter = UserValue::new(Arc::new(adapter));
    self
  }

  /// Choose whether a full user stash drops the arriving command or fails the actor.
  pub fn with_stash_overflow_failure(mut self, fail: bool) -> Self {
    self.config.settings.stash_overflow_strategy =
      if fail { TypedStashOverflowStrategy::Fail } else { TypedStashOverflowStrategy::Drop };
    self
  }
  /// Observe actor and persistence signals with the current state. The last argument of `value` is the
  /// [`last_sequence_number`](Self::last_sequence_number). It is `None` before the replay of the events
  /// starts, where Pekko throws because the state is no `WithSeqNrAccessible`
  /// (`EventSourcedBehavior.scala:116-128`, `ReplayingEvents.scala:91`, `Running.scala:260,740,905`).
  pub fn receive_signal(
    mut self,
    value: impl Fn(&S, &EffectorSignal, Option<u64>) -> Result<bool, ActorError> + Send + Sync + 'static,
  ) -> Self {
    self.config.signal_handler = DropOneByOne(Some(Arc::new(value)));
    self
  }
  /// Select the journal plugin.
  pub fn with_journal_plugin_id(mut self, value: PersistencePluginId) -> Self {
    self.config = self.config.with_journal_plugin(value);
    self
  }
  /// Select the snapshot store.
  pub fn with_snapshot_plugin_id(mut self, value: PersistencePluginId) -> Self {
    self.config = self.config.with_snapshot_plugin(value);
    self
  }
  /// Request snapshots after matching events.
  pub fn snapshot_when(mut self, value: impl Fn(&S, &E, u64) -> bool + Send + Sync + 'static) -> Self {
    self.config = self.config.with_snapshot_when(value);
    self
  }
  /// Set snapshot and deletion criteria.
  pub fn with_retention(mut self, value: RetentionCriteria) -> Self {
    self.config = self.config.with_retention(value);
    self
  }
  /// Derive journal tags from each event.
  pub fn with_tagger(mut self, value: impl Fn(&E) -> Vec<String> + Send + Sync + 'static) -> Self {
    self.config = self.config.with_tagger(value);
    self
  }
  /// Derive tags from the updated state and event.
  pub fn with_tagger_for_state(mut self, value: impl Fn(&S, &E) -> Vec<String> + Send + Sync + 'static) -> Self {
    self.config = self.config.with_tagger_for_state(value);
    self
  }
  /// Set the snapshot representation.
  pub fn snapshot_adapter(mut self, value: impl SnapshotAdapter<S>) -> Self {
    self.config = self.config.with_snapshot_adapter(value);
    self
  }
  /// Restart with backoff on journal failure.
  pub fn on_persist_failure(mut self, value: BackoffSupervisorStrategy) -> Self {
    self.config = self.config.with_on_persist_failure(value);
    self
  }
  /// Select the recovery strategy.
  pub fn with_recovery(mut self, value: Recovery) -> Self {
    self.config = self.config.with_recovery(value);
    self
  }
  /// Bound the internal and user stashes individually.
  pub fn with_stash_capacity(mut self, value: NonZeroU64) -> Self {
    self.config = self.config.with_stash_capacity(value);
    self
  }
  /// Allocate the user stash once per actor, outside the journal failure supervisor.
  pub fn into_behavior(self) -> Behavior<M> {
    let config = Arc::new(self.config);
    Behaviors::setup(move |_| {
      let capacity = usize::try_from(config.settings.stash_capacity.get()).unwrap_or(usize::MAX);
      let stash = Arc::new(UserStash::new(capacity));
      let fail = config.settings.stash_overflow_strategy.stops_actor();
      let handler = UserValue::new(Arc::clone(&self.handler));
      let behavior = EventSourcedEffector::behavior_with_shared_config(
        Arc::clone(&config),
        Some(stash.clone()),
        move |ctx, _, effector| {
          let handler = UserValue::new(Arc::clone(&handler));
          let commands = stash.clone();
          let behavior = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<M>, command: M| {
            // The handler may panic, and a second panic would end the process.
            let command = UserValue::new(command);
            let effect = effector.with_state(|s| handler(s, &command, &effector))?;
            dispatch(ctx, &effector, &commands, fail, command, effect)
          });
          stash.resume(ctx, behavior)
        },
      );
      if config.on_persist_failure.is_some() {
        return behavior;
      }
      // The default strategy stops the actor here, so that a supervisor around it never restarts
      // it after a journal failure (EventSourcedBehaviorImpl.scala:120,253).
      Behaviors::supervise(behavior).on_failure::<JournalFailureError>(SupervisorStrategy::stop())
    })
  }
}
